# 📘 Modbus RTU & MQTT Register Mapping - DAT / INVT Energy Management System

This document defines the Modbus RTU register map and corresponding MQTT payload keys for the industrial energy monitoring and automation system managed via DAT and INVT IoT Gateways. The system caches data from multi-function energy meters (SELEC MFM384, SELEC EM4M) and variable frequency drives (INVT GD290) connected to an industrial PLC, transmitting periodic snapshots via MQTT protocol.

## ⚙️ System Configuration & Network Topology

| Parameter | Value / Description |
|-----------|---------------------|
| **MQTT Protocol** | `mqtt://58.84.1.51:1883` (tcp) |
| **Client ID** | `tanwsl` |
| **Username** | `iwoclouddat` |
| **Baudrate (RS485)** | 9600 bps / 19200 bps |
| **Data Frame (RS485)** | 8 data bits, 1 stop bit, No parity (8N1) |
| **Gateway Trạm Tổng** | Serial `F06265036767` (Topic: `iwoclouddat/DAT/DAT_COMMON_0000/F06265036767/r`) |
| **Gateway PMSM & Motor** | Serial `F06265036790` (Topic: `iwoclouddat/DAT/DAT_COMMON_0000/F06265036790/r`) |
| **Gateway Trạm 4 Bơm** | Serial `I06228043144` (Topic: `iwoclouddat/DAT/INVT_COMMON_0000/I06228043144/r`) |

---

## 📑 Register Map

### ⚡ 0x0000 – Trạm Tổng Điện Năng: SELEC MFM384 (Nhóm 3 - Đo lường)

> **Topic**: `iwoclouddat/DAT/DAT_COMMON_0000/F06265036767/r`  
> **Function Code**: `0x03` (Read Holding Registers) / `0x04` (Read Input Registers)  
> **Data Format**: 32-bit Float (IEEE 754, Big-Endian / ABCD word order spanning 2 consecutive 16-bit registers).

| Modbus Address | Hex Offset | MQTT Key | Parameter Name | Unit | Description | Data Type | Raw MQTT Words | Real Sample Value | Access |
|----------------|------------|----------|----------------|------|-------------|-----------|----------------|-------------------|--------|
| `30001–30002` | `0x0000–0x0001` | `a0, a1` | `voltage_phase_a_v` | V | Điện áp pha A (V1N) | `float32` | `17245, 36700` | **221.56 V** | Read Only |
| `30003–30004` | `0x0002–0x0003` | `a2, a3` | `voltage_phase_b_v` | V | Điện áp pha B (V2N) | `float32` | `17264, 62915` | **240.96 V** | Read Only |
| `30005–30006` | `0x0004–0x0005` | `a4, a5` | `voltage_phase_c_v` | V | Điện áp pha C (V3N) | `float32` | `17246, 3277` | **222.05 V** | Read Only |
| `30017–30018` | `0x0010–0x0011` | `a16, a17` | `current_phase_a_a` | A | Dòng điện pha A (I1) | `float32` | `16574, 47186` | **5.96 A** | Read Only |
| `30019–30020` | `0x0012–0x0013` | `a18, a19` | `current_phase_b_a` | A | Dòng điện pha B (I2) | `float32` | `16377, 22544` | **1.95 A** | Read Only |
| `30021–30022` | `0x0014–0x0015` | `a20, a21` | `current_phase_c_a` | A | Dòng điện pha C (I3) | `float32` | `16605, 24642` | **6.92 A** | Read Only |
| `30023–30024` | `0x0016–0x0017` | `a22, a23` | `average_current_a` | A | Dòng điện trung bình (I avg) | `float32` | `16542, 9437` | **4.94 A** | Read Only |
| `30025–30026` | `0x0018–0x0019` | `a24, a25` | `active_power_phase_a_kw` | kW | Công suất tác dụng pha A (P1) | `float32` | `15785, 38057` | **0.08 kW** | Read Only |
| `30027–30028` | `0x001A–0x001B` | `a26, a27` | `active_power_phase_b_kw` | kW | Công suất tác dụng pha B (P2) | `float32` | `48560, 32087` | **-0.09 kW** | Read Only |
| `30029–30030` | `0x001C–0x001D` | `a28, a29` | `active_power_phase_c_kw` | kW | Công suất tác dụng pha C (P3) | `float32` | `16313, 39216` | **1.45 kW** | Read Only |
| `30037–30038` | `0x0024–0x0025` | `a36, a37` | `reactive_power_phase_a_kvar` | kVAr | Công suất phản kháng pha A (Q1) | `float32` | `16296, 45291` | **1.32 kVAr** | Read Only |
| `30039–30040` | `0x0026–0x0027` | `a38, a39` | `reactive_power_phase_b_kvar` | kVAr | Công suất phản kháng pha B (Q2) | `float32` | `48876, 15909` | **-0.46 kVAr** | Read Only |
| `30041–30042` | `0x0028–0x0029` | `a40, a41` | `reactive_power_phase_c_kvar` | kVAr | Công suất phản kháng pha C (Q3) | `float32` | `48897, 55537` | **-0.51 kVAr** | Read Only |
| `30043–30044` | `0x002A–0x002B` | `a42, a43` | `total_active_power_kw` | kW | Tổng công suất tác dụng (Total kW) | `float32` | `16313, 10918` | **1.45 kW** | Read Only |
| `30045–30046` | `0x002C–0x002D` | `a44, a45` | `total_apparent_power_kva` | kVA | Tổng công suất biểu kiến (Total kVA) | `float32` | `16468, 56748` | **3.33 kVA** | Read Only |
| `30047–30048` | `0x002E–0x002F` | `a46, a47` | `total_reactive_power_kvar` | kVAr | Tổng công suất phản kháng (Total kVAr) | `float32` | `16050, 54183` | **0.35 kVAr** | Read Only |
| `30049–30050` | `0x0030–0x0031` | `a48, a49` | `power_factor_phase_a` | - | Hệ số công suất pha A (PF1) | `float32` | `15744, 26844` | **0.06** | Read Only |
| `30051–30052` | `0x0032–0x0033` | `a50, a51` | `power_factor_phase_b` | - | Hệ số công suất pha B (PF2) | `float32` | `48699, 59245` | **-0.18** | Read Only |
| `30053–30054` | `0x0034–0x0035` | `a52, a53` | `power_factor_phase_c` | - | Hệ số công suất pha C (PF3) | `float32` | `16241, 41838` | **0.94** | Read Only |
| `30055–30056` | `0x0036–0x0037` | `a54, a55` | `total_power_factor` | - | Hệ số công suất tổng (Total PF) | `float32` | `16248, 54526` | **0.97** | Read Only |
| `30057–30058` | `0x0038–0x0039` | `a56, a57` | `frequency_hz` | Hz | Tần số điện lưới (Frequency) | `float32` | `16968, 12059` | **50.05 Hz** | Read Only |
| `30059–30060` | `0x003A–0x003B` | `a58, a59` | `active_energy_import_kwh` | kWh | Điện năng tác dụng nhập (Total kWh Import) | `float32` | `-, 63078` | **N/A kWh** | Read Only |
| `30065–30066` | `0x0040–0x0041` | `a64, a65` | `daily_max_active_power_kw` | kW | Công suất tác dụng cực đại (kW MAX Demand) | `float32` | `-, -` | **N/A kW** | Read Only |
| `30067–30068` | `0x0042–0x0043` | `a66, a67` | `daily_min_active_power_kw` | kW | Công suất tác dụng cực tiểu (kW MIN Demand) | `float32` | `-, -` | **N/A kW** | Read Only |
| `30073–30074` | `0x0048–0x0049` | `a72, a73` | `peak_apparent_power_kva` | kVA | Công suất biểu kiến cực đại (kVA MAX Demand) | `float32` | `-, -` | **N/A kVA** | Read Only |
| `30075–30076` | `0x004A–0x004B` | `a74, a75` | `active_energy_export_kwh` | kWh | Điện năng tác dụng xuất (Total kWh Export) | `float32` | `-, -` | **N/A kWh** | Read Only |
| `30103–30104` | `0x0066–0x0067` | `a102, a103` | `peak_current_phase_a_a` | A | Dòng điện cực đại pha A (Max I1) | `float32` | `-, -` | **N/A A** | Read Only |
| `30105–30106` | `0x0068–0x0069` | `a104, a105` | `peak_current_phase_b_a` | A | Dòng điện cực đại pha B (Max I2) | `float32` | `-, -` | **N/A A** | Read Only |
| `30107–30108` | `0x006A–0x006B` | `a106, a107` | `peak_current_phase_c_a` | A | Dòng điện cực đại pha C (Max I3) | `float32` | `-, -` | **N/A A** | Read Only |
| `30145–30146` | `0x0090–0x0091` | `a144, a145` | `thd_voltage_phase_a_percent` | % | Độ méo sóng hài điện áp pha A (THD V1) | `float32` | `16524, 52429` | **4.40 %** | Read Only |
| `30147–30148` | `0x0092–0x0093` | `a146, a147` | `thd_voltage_phase_b_percent` | % | Độ méo sóng hài điện áp pha B (THD V2) | `float32` | `16505, 39322` | **3.90 %** | Read Only |
| `30149–30150` | `0x0094–0x0095` | `a148, a149` | `thd_voltage_phase_c_percent` | % | Độ méo sóng hài điện áp pha C (THD V3) | `float32` | `16547, 13107` | **5.10 %** | Read Only |
| `30157–30158` | `0x009C–0x009D` | `a156, a157` | `thd_current_phase_a_percent` | % | Độ méo sóng hài dòng điện pha A (THD I1) | `float32` | `17095, 52429` | **99.90 %** | Read Only |
| `30159–30160` | `0x009E–0x009F` | `a158, a159` | `thd_current_phase_b_percent` | % | Độ méo sóng hài dòng điện pha B (THD I2) | `float32` | `16921, 13107` | **38.30 %** | Read Only |
| `30161–30162` | `0x00A0–0x00A1` | `a160, a161` | `thd_current_phase_c_percent` | % | Độ méo sóng hài dòng điện pha C (THD I3) | `float32` | `16821, 39322` | **22.70 %** | Read Only |

### ⚙️ 0x0002 – Trạm Tổng: Cấu Hình Tỷ Số CT/PT & Reset (Nhóm 4)

| Modbus Address | Hex Offset | MQTT Key | Parameter Name | Unit | Description | Data Type | Notes / Command Values | Raw Sample | Access |
|----------------|------------|----------|----------------|------|-------------|-----------|------------------------|------------|--------|
| `40003` | `0x0002` | `a2` | `ct_secondary_a` | A | Dòng thứ cấp biến dòng CT | `uint16` | Thường cài 1A hoặc 5A | `17264` | Read/Write |
| `40004` | `0x0003` | `a3` | `ct_primary_a` | A | Dòng sơ cấp biến dòng CT | `uint16` | 100A, 200A, 400A... | `62915` | Read/Write |
| `40005` | `0x0004` | `a4` | `pt_secondary_v` | V | Áp thứ cấp biến điện áp PT | `uint16` | 100V – 500V | `17246` | Read/Write |
| `40006–40007` | `0x0005–0x0006` | `a5, a6` | `pt_primary_v` | V | Áp sơ cấp biến điện áp PT | `float32` | Tỷ số biến áp lưới trung thế | `3277, 17252` | Read/Write |
| `40014` | `0x000D` | `a13` | `reset_kWh` | - | Lệnh xóa điện năng tiêu thụ kWh | `uint16` | Ghi `1` để Reset kWh | `20644` | Read/Write |
| `40015` | `0x000E` | `a14` | `reset_kVAh` | - | Lệnh xóa điện năng biểu kiến kVAh | `uint16` | Ghi `1` để Reset kVAh | `17349` | Read/Write |
| `40016` | `0x000F` | `a15` | `reset_kVArh` | - | Lệnh xóa điện năng phản kháng kVArh | `uint16` | Ghi `1` để Reset kVArh | `25887` | Read/Write |
| `40038` | `0x0025` | `a37` | `reset_max_kW` | - | Lệnh xóa công suất cực đại MAX kW | `uint16` | Ghi `1` để Reset Max Demand kW | `45291` | Read/Write |
| `40040` | `0x0027` | `a39` | `reset_max_kVAr` | - | Lệnh xóa công suất cực đại MAX kVAr | `uint16` | Ghi `1` để Reset Max kVAr | `15909` | Read/Write |
| `40042` | `0x0029` | `a41` | `reset_max_kVA` | - | Lệnh xóa công suất cực đại MAX kVA | `uint16` | Ghi `1` để Reset Max kVA | `55537` | Read/Write |

---

### ⚙️ 0x00C8 – Trạm Nhánh PMSM: Meter 1 (SELEC EM4M - Vùng D200 đến D267)

> **Topic**: `iwoclouddat/DAT/DAT_COMMON_0000/F06265036790/r`  
> **Topology**: PLC là Modbus Master đọc Meter SELEC EM4M rồi lưu vào vùng nhớ thanh ghi `D200..D267` (Little-Endian Word / CDAB Word Order).

| PLC Register | Hex Address | MQTT Key | Parameter Name | Unit | Description | Data Type | Raw MQTT Words | Real Sample Value | Access |
|--------------|-------------|----------|----------------|------|-------------|-----------|----------------|-------------------|--------|
| `D200–D201` | `0x00C8–0x00C9` | `200, 201` | `voltage_phase_a_v` | V | Điện áp pha A (V1N) | `float32` | `17039, 17247` | **223.26 V** | Read Only |
| `D202–D203` | `0x00CA–0x00CB` | `202, 203` | `voltage_phase_b_v` | V | Điện áp pha B (V2N) | `float32` | `36045, 17259` | **235.55 V** | Read Only |
| `D204–D205` | `0x00CC–0x00CD` | `204, 205` | `voltage_phase_c_v` | V | Điện áp pha C (V3N) | `float32` | `59638, 17248` | **224.91 V** | Read Only |
| `D216–D217` | `0x00D8–0x00D9` | `216, 217` | `current_phase_a_a` | A | Dòng điện pha A (I1) | `float32` | `37015, 15759` | **0.07 A** | Read Only |
| `D218–D219` | `0x00DA–0x00DB` | `218, 219` | `current_phase_b_a` | A | Dòng điện pha B (I2) | `float32` | `0, 0` | **0.00 A** | Read Only |
| `D220–D221` | `0x00DC–0x00DD` | `220, 221` | `current_phase_c_a` | A | Dòng điện pha C (I3) | `float32` | `8598, 15758` | **0.07 A** | Read Only |
| `D222–D223` | `0x00DE–0x00DF` | `222, 223` | `average_current_a` | A | Dòng điện trung bình (I avg) | `float32` | `30409, 15678` | **0.05 A** | Read Only |
| `D224–D225` | `0x00E0–0x00E1` | `224, 225` | `active_power_phase_a_kw` | kW | Công suất tác dụng pha A (P1) | `float32` | `40719, 15285` | **0.01 kW** | Read Only |
| `D226–D227` | `0x00E2–0x00E3` | `226, 227` | `active_power_phase_b_kw` | kW | Công suất tác dụng pha B (P2) | `float32` | `0, 0` | **0.00 kW** | Read Only |
| `D228–D229` | `0x00E4–0x00E5` | `228, 229` | `active_power_phase_c_kw` | kW | Công suất tác dụng pha C (P3) | `float32` | `14676, 15262` | **0.00 kW** | Read Only |
| `D230–D231` | `0x00E6–0x00E7` | `230, 231` | `reactive_power_phase_a_kvar` | kVAr | Công suất phản kháng pha A (Q1) | `float32` | `17610, 15116` | **0.00 kVAr** | Read Only |
| `D232–D233` | `0x00E8–0x00E9` | `232, 233` | `reactive_power_phase_b_kvar` | kVAr | Công suất phản kháng pha B (Q2) | `float32` | `0, 0` | **0.00 kVAr** | Read Only |
| `D234–D235` | `0x00EA–0x00EB` | `234, 235` | `reactive_power_phase_c_kvar` | kVAr | Công suất phản kháng pha C (Q3) | `float32` | `14487, 47896` | **-0.00 kVAr** | Read Only |
| `D242–D243` | `0x00F2–0x00F3` | `242, 243` | `total_active_power_kw` | kW | Tổng công suất tác dụng (Total kW) | `float32` | `30499, 15411` | **0.01 kW** | Read Only |
| `D244–D245` | `0x00F4–0x00F5` | `244, 245` | `total_reactive_power_kvar` | kVAr | Tổng công suất phản kháng (Total kVAr) | `float32` | `10066, 14681` | **0.00 kVAr** | Read Only |
| `D246–D247` | `0x00F6–0x00F7` | `246, 247` | `total_apparent_power_kva` | kVA | Tổng công suất biểu kiến (Total kVA) | `float32` | `45975, 15616` | **0.03 kVA** | Read Only |
| `D254–D255` | `0x00FE–0x00FF` | `254, 255` | `power_factor_phase_a` | - | Hệ số công suất pha A (PF1) | `float32` | `0, 16256` | **1.00** | Read Only |
| `D256–D257` | `0x0100–0x0101` | `256, 257` | `power_factor_phase_b` | - | Hệ số công suất pha B (PF2) | `float32` | `0, 16256` | **1.00** | Read Only |
| `D258–D259` | `0x0102–0x0103` | `258, 259` | `power_factor_phase_c` | - | Hệ số công suất pha C (PF3) | `float32` | `0, 16256` | **1.00** | Read Only |
| `D260–D261` | `0x0104–0x0105` | `260, 261` | `total_power_factor` | - | Hệ số công suất tổng (Total PF) | `float32` | `62181, 16255` | **1.00** | Read Only |
| `D262–D263` | `0x0106–0x0107` | `262, 263` | `frequency_hz` | Hz | Tần số điện lưới (Frequency) | `float32` | `26214, 16968` | **50.10 Hz** | Read Only |
| `D264` | `0x0108` | `264` | `reset_kW` | - | Lệnh xóa công suất cực đại MAX kW | `uint16` | `0` | **Command (1=Reset)** | Read/Write |
| `D265` | `0x0109` | `265` | `reset_kVAr` | - | Lệnh xóa công suất phản kháng MAX kVAr | `uint16` | `0` | **Command (1=Reset)** | Read/Write |
| `D266` | `0x010A` | `266` | `reset_kVA` | - | Lệnh xóa công suất biểu kiến MAX kVA | `uint16` | `0` | **Command (1=Reset)** | Read/Write |

### ⚙️ 0x012C – Trạm Nhánh PMSM: Meter 2 (SELEC EM4M - Vùng D300 đến D367)

| PLC Register | Hex Address | MQTT Key | Parameter Name | Unit | Description | Data Type | Raw MQTT Words | Real Sample Value | Access |
|--------------|-------------|----------|----------------|------|-------------|-----------|----------------|-------------------|--------|
| `D300–D301` | `0x012C–0x012D` | `300, 301` | `voltage_phase_a_v` | V | Điện áp pha A (V1N) | `float32` | `19005, 17247` | **223.29 V** | Read Only |
| `D302–D303` | `0x012E–0x012F` | `302, 303` | `voltage_phase_b_v` | V | Điện áp pha B (V2N) | `float32` | `14418, 17260` | **236.22 V** | Read Only |
| `D304–D305` | `0x0130–0x0131` | `304, 305` | `voltage_phase_c_v` | V | Điện áp pha C (V3N) | `float32` | `51773, 17247` | **223.79 V** | Read Only |
| `D316–D317` | `0x013C–0x013D` | `316, 317` | `current_phase_a_a` | A | Dòng điện pha A (I1) | `float32` | `0, 0` | **0.00 A** | Read Only |
| `D318–D319` | `0x013E–0x013F` | `318, 319` | `current_phase_b_a` | A | Dòng điện pha B (I2) | `float32` | `0, 0` | **0.00 A** | Read Only |
| `D320–D321` | `0x0140–0x0141` | `320, 321` | `current_phase_c_a` | A | Dòng điện pha C (I3) | `float32` | `0, 0` | **0.00 A** | Read Only |
| `D322–D323` | `0x0142–0x0143` | `322, 323` | `average_current_a` | A | Dòng điện trung bình (I avg) | `float32` | `0, 0` | **0.00 A** | Read Only |
| `D324–D325` | `0x0144–0x0145` | `324, 325` | `active_power_phase_a_kw` | kW | Công suất tác dụng pha A (P1) | `float32` | `0, 0` | **0.00 kW** | Read Only |
| `D326–D327` | `0x0146–0x0147` | `326, 327` | `active_power_phase_b_kw` | kW | Công suất tác dụng pha B (P2) | `float32` | `0, 0` | **0.00 kW** | Read Only |
| `D328–D329` | `0x0148–0x0149` | `328, 329` | `active_power_phase_c_kw` | kW | Công suất tác dụng pha C (P3) | `float32` | `0, 0` | **0.00 kW** | Read Only |
| `D330–D331` | `0x014A–0x014B` | `330, 331` | `reactive_power_phase_a_kvar` | kVAr | Công suất phản kháng pha A (Q1) | `float32` | `0, 0` | **0.00 kVAr** | Read Only |
| `D332–D333` | `0x014C–0x014D` | `332, 333` | `reactive_power_phase_b_kvar` | kVAr | Công suất phản kháng pha B (Q2) | `float32` | `0, 0` | **0.00 kVAr** | Read Only |
| `D334–D335` | `0x014E–0x014F` | `334, 335` | `reactive_power_phase_c_kvar` | kVAr | Công suất phản kháng pha C (Q3) | `float32` | `0, 0` | **0.00 kVAr** | Read Only |
| `D342–D343` | `0x0156–0x0157` | `342, 343` | `total_active_power_kw` | kW | Tổng công suất tác dụng (Total kW) | `float32` | `0, 0` | **0.00 kW** | Read Only |
| `D344–D345` | `0x0158–0x0159` | `344, 345` | `total_reactive_power_kvar` | kVAr | Tổng công suất phản kháng (Total kVAr) | `float32` | `0, 0` | **0.00 kVAr** | Read Only |
| `D346–D347` | `0x015A–0x015B` | `346, 347` | `total_apparent_power_kva` | kVA | Tổng công suất biểu kiến (Total kVA) | `float32` | `0, 0` | **0.00 kVA** | Read Only |
| `D354–D355` | `0x0162–0x0163` | `354, 355` | `power_factor_phase_a` | - | Hệ số công suất pha A (PF1) | `float32` | `0, 16256` | **1.00** | Read Only |
| `D356–D357` | `0x0164–0x0165` | `356, 357` | `power_factor_phase_b` | - | Hệ số công suất pha B (PF2) | `float32` | `0, 16256` | **1.00** | Read Only |
| `D358–D359` | `0x0166–0x0167` | `358, 359` | `power_factor_phase_c` | - | Hệ số công suất pha C (PF3) | `float32` | `0, 16256` | **1.00** | Read Only |
| `D360–D361` | `0x0168–0x0169` | `360, 361` | `total_power_factor` | - | Hệ số công suất tổng (Total PF) | `float32` | `0, 16256` | **1.00** | Read Only |
| `D362–D363` | `0x016A–0x016B` | `362, 363` | `frequency_hz` | Hz | Tần số điện lưới (Frequency) | `float32` | `26214, 16968` | **50.10 Hz** | Read Only |
| `D364` | `0x016C` | `364` | `reset_kW` | - | Lệnh xóa công suất cực đại MAX kW | `uint16` | `0` | **Command (1=Reset)** | Read/Write |
| `D365` | `0x016D` | `365` | `reset_kVAr` | - | Lệnh xóa công suất phản kháng MAX kVAr | `uint16` | `0` | **Command (1=Reset)** | Read/Write |
| `D366` | `0x016E` | `366` | `reset_kVA` | - | Lệnh xóa công suất biểu kiến MAX kVA | `uint16` | `0` | **Command (1=Reset)** | Read/Write |

### 🏎️ 0x0190 – Trạm Nhánh PMSM: Biến Tần INVT GD290 (Vùng D400 đến D442 & D500 đến D542)

| PLC Register | Hex Address | MQTT Key | Parameter Name | Unit | Description | Data Type | Scaling / Bitmask | Raw Sample | Access |
|--------------|-------------|----------|----------------|------|-------------|-----------|--------------------|------------|--------|
| `D400` | `0x0190` | `400` | `vfd_control_cmd` | - | Lệnh điều khiển biến tần | `uint16` | 1=Chạy thuận (FWD), 2=Chạy nghịch (REV), 5=Dừng, 7=Reset lỗi | `63616` | Read/Write |
| `D401` | `0x0191` | `401` | `vfd_set_freq_hz` | Hz | Tần số cài đặt ngõ ra | `uint16` | Chia 100.0 (vd: 5000 = 50.00 Hz) | `18313` | Read/Write |
| `D402` | `0x0192` | `402` | `vfd_run_freq_hz` | Hz | Tần số thực tế biến tần chạy | `uint16` | Chia 100.0 (vd: 5000 = 50.00 Hz) | `39485` | Read Only |
| `D403` | `0x0193` | `403` | `vfd_output_v` | V | Điện áp ngõ ra biến tần | `uint16` | Điện áp hiệu dụng cấp động cơ | `17584` | Read Only |
| `D404` | `0x0194` | `404` | `vfd_output_current_a` | A | Dòng điện ngõ ra biến tần | `uint16` | Chia 10.0 (vd: 154 = 15.4 A) | `0` | Read Only |
| `D405` | `0x0195` | `405` | `vfd_motor_speed_rpm` | RPM | Tốc độ quay động cơ | `uint16` | Vòng/phút thực tế | `0` | Read Only |
| `D406` | `0x0196` | `406` | `vfd_output_torque_pct` | % | Mô-men xoắn ngõ ra | `uint16` | Chia 10.0 (vd: 1000 = 100.0% định mức) | `0` | Read Only |
| `D407` | `0x0197` | `407` | `vfd_output_power_kw` | kW | Công suất ngõ ra biến tần | `uint16` | Chia 10.0 | `0` | Read Only |
| `D408` | `0x0198` | `408` | `vfd_bus_voltage_v` | V | Điện áp DC Bus | `uint16` | Điện áp một chiều DC Bus (vd: 540V) | `0` | Read Only |
| `D409` | `0x0199` | `409` | `vfd_fault_code` | - | Mã lỗi biến tần | `uint16` | 0=Bình thường, tra cứu theo manual GD290 | `0` | Read Only |
| `D410` | `0x019A` | `410` | `vfd_status_word` | bitmask | Trạng thái biến tần | `uint16` | Bit 0: Ready, Bit 1: Running, Bit 2: Fault, Bit 3: Reverse | `0` | Read Only |
| `D500–D542` | `0x01F4–0x021E` | `500..` | `motor2_vfd_params` | - | Thông số biến tần động cơ không đồng bộ (Motor 2) | `uint16[43]` | Tương ứng cấu trúc giám sát Motor 1 | `0` | Read Only |

---

### 💧 0x0000 – Trạm Nhánh 4 Bơm: SELEC EM4M (Nhóm 3 - Đo lường)

> **Topic**: `iwoclouddat/DAT/INVT_COMMON_0000/I06228043144/r`  
> **Hardware**: SELEC EM4M đo trực tiếp 100A kết nối qua Gateway INVT IoT.  
> **Data Format**: 32-bit Float (IEEE 754, Big-Endian / ABCD word order).

| Modbus Address | Hex Offset | MQTT Key | Parameter Name | Unit | Description | Data Type | Raw MQTT Words | Real Sample Value | Access |
|----------------|------------|----------|----------------|------|-------------|-----------|----------------|-------------------|--------|
| `30001–30002` | `0x0000–0x0001` | `a0, a1` | `voltage_phase_a_v` | V | Điện áp pha A (V1N) | `float32` | `17250, 32768` | **226.50 V** | Read Only |
| `30003–30004` | `0x0002–0x0003` | `a2, a3` | `voltage_phase_b_v` | V | Điện áp pha B (V2N) | `float32` | `17257, 34734` | **233.53 V** | Read Only |
| `30005–30006` | `0x0004–0x0005` | `a4, a5` | `voltage_phase_c_v` | V | Điện áp pha C (V3N) | `float32` | `17246, 60293` | **222.92 V** | Read Only |
| `30017–30018` | `0x0010–0x0011` | `a16, a17` | `current_phase_a_a` | A | Dòng điện pha A (I1) | `float32` | `15884, 25585` | **0.14 A** | Read Only |
| `30019–30020` | `0x0012–0x0013` | `a18, a19` | `current_phase_b_a` | A | Dòng điện pha B (I2) | `float32` | `15695, 16882` | **0.05 A** | Read Only |
| `30021–30022` | `0x0014–0x0015` | `a20, a21` | `current_phase_c_a` | A | Dòng điện pha C (I3) | `float32` | `15741, 62390` | **0.06 A** | Read Only |
| `30023–30024` | `0x0016–0x0017` | `a22, a23` | `average_current_a` | A | Dòng điện trung bình (I avg) | `float32` | `15786, 25795` | **0.08 A** | Read Only |
| `30025–30026` | `0x0018–0x0019` | `a24, a25` | `active_power_phase_a_kw` | kW | Công suất tác dụng pha A (P1) | `float32` | `15517, 17584` | **0.02 kW** | Read Only |
| `30027–30028` | `0x001A–0x001B` | `a26, a27` | `active_power_phase_b_kw` | kW | Công suất tác dụng pha B (P2) | `float32` | `15253, 18038` | **0.00 kW** | Read Only |
| `30029–30030` | `0x001C–0x001D` | `a28, a29` | `active_power_phase_c_kw` | kW | Công suất tác dụng pha C (P3) | `float32` | `15312, 61833` | **0.01 kW** | Read Only |
| `30031–30032` | `0x001E–0x001F` | `a30, a31` | `reactive_power_phase_a_kvar` | kVAr | Công suất phản kháng pha A (Q1) | `float32` | `48257, 31239` | **-0.02 kVAr** | Read Only |
| `30033–30034` | `0x0020–0x0021` | `a32, a33` | `reactive_power_phase_b_kvar` | kVAr | Công suất phản kháng pha B (Q2) | `float32` | `48107, 44163` | **-0.01 kVAr** | Read Only |
| `30035–30036` | `0x0022–0x0023` | `a34, a35` | `reactive_power_phase_c_kvar` | kVAr | Công suất phản kháng pha C (Q3) | `float32` | `48082, 4252` | **-0.01 kVAr** | Read Only |
| `30043–30044` | `0x002A–0x002B` | `a42, a43` | `total_active_power_kw` | kW | Tổng công suất tác dụng (Total kW) | `float32` | `15606, 53936` | **0.03 kW** | Read Only |
| `30045–30046` | `0x002C–0x002D` | `a44, a45` | `total_reactive_power_kvar` | kVAr | Tổng công suất phản kháng (Total kVAr) | `float32` | `48368, 59728` | **-0.03 kVAr** | Read Only |
| `30047–30048` | `0x002E–0x002F` | `a46, a47` | `total_apparent_power_kva` | kVA | Tổng công suất biểu kiến (Total kVA) | `float32` | `15720, 13471` | **0.06 kVA** | Read Only |
| `30049–30050` | `0x0030–0x0031` | `a48, a49` | `power_factor_phase_a` | - | Hệ số công suất pha A (PF1) | `float32` | `16198, 49703` | **0.78** | Read Only |
| `30051–30052` | `0x0032–0x0033` | `a50, a51` | `power_factor_phase_b` | - | Hệ số công suất pha B (PF2) | `float32` | `16256, 0` | **1.00** | Read Only |
| `30053–30054` | `0x0034–0x0035` | `a52, a53` | `power_factor_phase_c` | - | Hệ số công suất pha C (PF3) | `float32` | `16256, 0` | **1.00** | Read Only |
| `30055–30056` | `0x0036–0x0037` | `a54, a55` | `total_power_factor` | - | Hệ số công suất tổng (Total PF) | `float32` | `16182, 31248` | **0.71** | Read Only |
| `30057–30058` | `0x0038–0x0039` | `a56, a57` | `frequency_hz` | Hz | Tần số điện lưới (Frequency) | `float32` | `16968, 26214` | **50.10 Hz** | Read Only |
| `30063–30064` | `0x003E–0x003F` | `a62, a63` | `active_energy_net_kwh` | kWh | Điện năng tác dụng Net (Total Net kWh) | `float32` | `16907, 28836` | **34.86 kWh** | Read Only |
| `30071–30072` | `0x0046–0x0047` | `a70, a71` | `peak_active_power_kw` | kW | Công suất cực đại (Max DMD Active Power) | `float32` | `16345, 44674` | **1.70 kW** | Read Only |
| `30075–30076` | `0x004A–0x004B` | `a74, a75` | `peak_apparent_power_kva` | kVA | Công suất biểu kiến cực đại (Max DMD kVA) | `float32` | `16493, 40832` | **3.71 kVA** | Read Only |
| `30077–30078` | `0x004C–0x004D` | `a76, a77` | `accumulated_energy_phase_a_kwh` | kWh | Điện năng tích lũy pha A (kWh1 Import) | `float32` | `16437, 49807` | **2.84 kWh** | Read Only |
| `30079–30080` | `0x004E–0x004F` | `a78, a79` | `accumulated_energy_phase_b_kwh` | kWh | Điện năng tích lũy pha B (kWh2 Import) | `float32` | `16433, 60293` | **2.78 kWh** | Read Only |
| `30081–30082` | `0x0050–0x0051` | `a80, a81` | `accumulated_energy_phase_c_kwh` | kWh | Điện năng tích lũy pha C (kWh3 Import) | `float32` | `16394, 57672` | **2.17 kWh** | Read Only |
| `30089–30090` | `0x0058–0x0059` | `a88, a89` | `active_energy_import_kwh` | kWh | Điện năng tác dụng nhập (Total kWh Import) | `float32` | `16744, 52429` | **14.55 kWh** | Read Only |
| `30091–30092` | `0x005A–0x005B` | `a90, a91` | `active_energy_export_kwh` | kWh | Điện năng tác dụng xuất (Total kWh Export) | `float32` | `0, 0` | **0.00 kWh** | Read Only |

### 💧 0x0011 – Trạm Nhánh 4 Bơm: Lệnh Reset (Nhóm 4)

| Modbus Address | Hex Offset | MQTT Key | Parameter Name | Unit | Description | Data Type | Notes / Command Values | Raw Sample | Access |
|----------------|------------|----------|----------------|------|-------------|-----------|------------------------|------------|--------|
| `40018` | `0x0011` | `17` | `reset_max_demand_kW` | - | Lệnh xóa công suất cực đại (Reset Max Demand) | `uint16` | Ghi `1` để Reset | `0` | Read/Write |
| `40041` | `0x0028` | `40` | `reset_mains_kWh` | - | Lệnh xóa điện năng lưới kWh (Reset Mains kWh) | `uint16` | Ghi `1` để Reset | `0` | Read/Write |
| `40042` | `0x0029` | `41` | `reset_mains_kVArh` | - | Lệnh xóa điện năng phản kháng (Reset Mains kVArh) | `uint16` | Ghi `1` để Reset | `0` | Read/Write |
| `40043` | `0x002A` | `42` | `reset_mains_kVAh` | - | Lệnh xóa điện năng biểu kiến (Reset Mains kVAh) | `uint16` | Ghi `1` để Reset | `0` | Read/Write |

---

## 📝 Notes & Data Type Specifications

- **Modbus Data Representation**:

  - `uint16`: 1 thanh ghi đơn 16-bit nguyên không dấu (0 đến 65535).

  - `int16`: 1 thanh ghi đơn 16-bit có dấu bù hai (-32768 đến 32767).

  - `float32`: 2 thanh ghi liên tiếp tạo thành số thực dấu chấm động 32-bit theo chuẩn **IEEE 754**.

    - **Word Order Trạm Tổng & Trạm 4 Bơm (SELEC MFM384 / EM4M qua Gateway DAT)**: **Big-Endian Float (ABCD)** (Word cao trước, Word thấp sau).

    - **Word Order Trạm PMSM (PLC Mitsubishi/INVT lưu vùng D)**: **Little-Endian Word (CDAB)** (Word thấp trước, Word cao sau).


- **Quy luật ánh xạ Modbus Offset sang MQTT Key**:

  - Với Gateway DAT/INVT truyền `a<N>`: `N` tương ứng trực tiếp với offset Modbus của thanh ghi (ví dụ `a0` = offset 0x0000, `a16` = offset 0x0010).

  - Với Gateway truyền số nguyên thuần túy `<N>` (như trạm PMSM): `N` tương ứng trực tiếp với địa chỉ thanh ghi Data `D<N>` trong bộ nhớ PLC.


---

## 🔁 Example Python Conversion Snippet

Ví dụ đoạn mã Python trích xuất và giải mã đúng giá trị đo lường thực tế từ chuỗi JSON MQTT:

```python
import struct

# 1. Giải mã Float32 chuẩn Big-Endian (ABCD) - Dùng cho Trạm Tổng & 4 Bơm
def decode_float_abcd(w1, w2):
    raw_bytes = struct.pack('>HH', int(w1), int(w2))
    return struct.unpack('>f', raw_bytes)[0]

# 2. Giải mã Float32 chuẩn Little-Endian Word (CDAB) - Dùng cho Trạm PMSM (PLC D-registers)
def decode_float_cdab(w1, w2):
    raw_bytes = struct.pack('<HH', int(w1), int(w2))
    return struct.unpack('<f', raw_bytes)[0]

# Ví dụ từ payload thực tế:
# Trạm Tổng: a0 = 17245, a1 = 36700
voltage_a = decode_float_abcd(17245, 36700)
print(f'Điện áp pha A Trạm Tổng: {voltage_a:.2f} V')  # Kết quả: 221.56 V

# Trạm PMSM: 200 = 17039, 201 = 17247
pmsm_voltage_a = decode_float_cdab(17039, 17247)
print(f'Điện áp pha A PMSM: {pmsm_voltage_a:.2f} V')  # Kết quả: 223.26 V
```
