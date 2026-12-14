# MFM384-R-C — MODBUS REGISTER ADDRESSES LIST

> Nguồn: *OP INST MFM384-R-C SERIES, OP396-V03 (Instruction Manual), Pages 3–4* — Selec Controls Pvt. Ltd.
> Giao tiếp: **RS485 / Modbus RTU**.

**Quy ước chung**

- **Input Registers (3xxxx)**: chỉ đọc, function code **FC 04 (Read Input Registers)**; kiểu **Float (32-bit IEEE 754)**, mỗi tham số dài **2 thanh ghi**.
- **Holding Registers (4xxxx)**: đọc/ghi; đọc **FC 03 (Read Holding Registers)**, ghi **FC 06 (Single)** / **FC 16 (Multiple)**; kiểu **Integer** (riêng `40005` PT primary dùng 2 thanh ghi).
- Offset PDU thực tế = địa chỉ − 30000 (input) hoặc − 40000 (holding); ví dụ `30000` = offset `0x00`, `40000` = offset `0x00`.
- Float 4 byte: **LSB (word thấp) ở thanh ghi địa chỉ thấp, MSB (word cao) ở thanh ghi địa chỉ cao**; đổi thứ tự byte tại `40070` (LSRF / MSRF).

## 1. Readable parameters — Input Registers (3xxxx)

`Length (Register) = 2` • `Data Structure = Float` (trừ `30132` Serial no kiểu Hex).

| Address (Dec) | Hex | Parameter | Description | Group | Length (Reg) | Data Structure |
|--------------:|----:|---|---|---|---:|---|
| 30000 | 0x00 | Voltage 1st Phase | Điện áp pha L1-N (V) | Voltage | 2 | Float |
| 30002 | 0x02 | Voltage 2nd Phase | Điện áp pha L2-N (V) | Voltage | 2 | Float |
| 30004 | 0x04 | Voltage 3rd Phase | Điện áp pha L3-N (V) | Voltage | 2 | Float |
| 30006 | 0x06 | Average Voltage LN | Điện áp pha trung bình L-N (V) | Voltage | 2 | Float |
| 30008 | 0x08 | Voltage V12 | Điện áp dây L1-L2, V12 (V) | Voltage | 2 | Float |
| 30010 | 0x0A | Voltage V23 | Điện áp dây L2-L3, V23 (V) | Voltage | 2 | Float |
| 30012 | 0x0C | Voltage V31 | Điện áp dây L3-L1, V31 (V) | Voltage | 2 | Float |
| 30014 | 0x0E | Average Voltage LL | Điện áp dây trung bình L-L (V) | Voltage | 2 | Float |
| 30016 | 0x10 | Current I1 | Dòng điện pha L1, I1 (A) | Current | 2 | Float |
| 30018 | 0x12 | Current I2 | Dòng điện pha L2, I2 (A) | Current | 2 | Float |
| 30020 | 0x14 | Current I3 | Dòng điện pha L3, I3 (A) | Current | 2 | Float |
| 30022 | 0x16 | Average Current | Dòng điện trung bình ba pha (A) | Current | 2 | Float |
| 30024 | 0x18 | kW1 | Công suất tác dụng pha 1 (kW) | Power | 2 | Float |
| 30026 | 0x1A | kW2 | Công suất tác dụng pha 2 (kW) | Power | 2 | Float |
| 30028 | 0x1C | kW3 | Công suất tác dụng pha 3 (kW) | Power | 2 | Float |
| 30030 | 0x1E | kVA1 | Công suất biểu kiến pha 1 (kVA) | Power | 2 | Float |
| 30032 | 0x20 | kVA2 | Công suất biểu kiến pha 2 (kVA) | Power | 2 | Float |
| 30034 | 0x22 | kVA3 | Công suất biểu kiến pha 3 (kVA) | Power | 2 | Float |
| 30036 | 0x24 | kVAr1 | Công suất phản kháng pha 1 (kVAr) | Power | 2 | Float |
| 30038 | 0x26 | kVAr2 | Công suất phản kháng pha 2 (kVAr) | Power | 2 | Float |
| 30040 | 0x28 | kVAr3 | Công suất phản kháng pha 3 (kVAr) | Power | 2 | Float |
| 30042 | 0x2A | Total kW | Tổng công suất tác dụng ba pha (kW) | Power | 2 | Float |
| 30044 | 0x2C | Total kVA | Tổng công suất biểu kiến ba pha (kVA) | Power | 2 | Float |
| 30046 | 0x2E | Total kVAr | Tổng công suất phản kháng ba pha (kVAr) | Power | 2 | Float |
| 30048 | 0x30 | PF1 | Hệ số công suất pha 1, PF1 | PF / Frequency | 2 | Float |
| 30050 | 0x32 | PF2 | Hệ số công suất pha 2, PF2 | PF / Frequency | 2 | Float |
| 30052 | 0x34 | PF3 | Hệ số công suất pha 3, PF3 | PF / Frequency | 2 | Float |
| 30054 | 0x36 | Average PF | Hệ số công suất trung bình ba pha | PF / Frequency | 2 | Float |
| 30056 | 0x38 | Frequency | Tần số lưới điện (Hz) | PF / Frequency | 2 | Float |
| 30058 | 0x3A | Import kWh | Năng lượng tác dụng nhập (Import, kWh) | Energy | 2 | Float |
| 30060 | 0x3C | Import kVAh (Import kVah) | Năng lượng biểu kiến nhập (Import, kVAh) | Energy | 2 | Float |
| 30062 | 0x3E | Import kVArh | Năng lượng phản kháng nhập (Import, kVArh) | Energy | 2 | Float |
| 30064 | 0x40 | kW MAX Active Power | Demand MAX công suất tác dụng (kW) | Demand MAX / MIN | 2 | Float |
| 30066 | 0x42 | kW MIN Active Power | Demand MIN công suất tác dụng (kW) | Demand MAX / MIN | 2 | Float |
| 30068 | 0x44 | kVar MAX Reactive Power | MAX công suất phản kháng (kVAr) | Demand MAX / MIN | 2 | Float |
| 30070 | 0x46 | kVar MIN Reactive Power | MIN công suất phản kháng (kVAr) | Demand MAX / MIN | 2 | Float |
| 30072 | 0x48 | kVA MAX Apparent Power | MAX công suất biểu kiến (kVA) | Demand MAX / MIN | 2 | Float |
| 30074 | 0x4A | Export kWh | Năng lượng tác dụng xuất (Export, kWh) | Energy | 2 | Float |
| 30076 | 0x4C | Export kVArh | Năng lượng phản kháng xuất (Export, kVArh) | Energy | 2 | Float |
| 30078 | 0x4E | MAX Voltage 1st Phase | MAX điện áp pha 1 (V) | Voltage MAX / MIN | 2 | Float |
| 30080 | 0x50 | MAX Voltage 2nd Phase | MAX điện áp pha 2 (V) | Voltage MAX / MIN | 2 | Float |
| 30082 | 0x52 | MAX Voltage 3rd Phase | MAX điện áp pha 3 (V) | Voltage MAX / MIN | 2 | Float |
| 30084 | 0x54 | MIN Voltage 1st Phase | MIN điện áp pha 1 (V) | Voltage MAX / MIN | 2 | Float |
| 30086 | 0x56 | MIN Voltage 2nd Phase | MIN điện áp pha 2 (V) | Voltage MAX / MIN | 2 | Float |
| 30088 | 0x58 | MIN Voltage 3rd Phase | MIN điện áp pha 3 (V) | Voltage MAX / MIN | 2 | Float |
| 30090 | 0x5A | MAX Voltage V12 | MAX điện áp dây V12 (V) | Voltage MAX / MIN | 2 | Float |
| 30092 | 0x5C | MAX Voltage V23 | MAX điện áp dây V23 (V) | Voltage MAX / MIN | 2 | Float |
| 30094 | 0x5E | MAX Voltage V31 | MAX điện áp dây V31 (V) | Voltage MAX / MIN | 2 | Float |
| 30096 | 0x60 | MIN Voltage V12 | MIN điện áp dây V12 (V) | Voltage MAX / MIN | 2 | Float |
| 30098 | 0x62 | MIN Voltage V23 | MIN điện áp dây V23 (V) | Voltage MAX / MIN | 2 | Float |
| 30100 | 0x64 | MIN Voltage V31 | MIN điện áp dây V31 (V) | Voltage MAX / MIN | 2 | Float |
| 30102 | 0x66 | MAX Current I1 | MAX dòng pha L1, I1 (A) | Current MAX / MIN | 2 | Float |
| 30104 | 0x68 | MAX Current I2 | MAX dòng pha L2, I2 (A) | Current MAX / MIN | 2 | Float |
| 30106 | 0x6A | MAX Current I3 | MAX dòng pha L3, I3 (A) | Current MAX / MIN | 2 | Float |
| 30108 | 0x6C | MIN Current I1 | MIN dòng pha L1, I1 (A) | Current MAX / MIN | 2 | Float |
| 30110 | 0x6E | MIN Current I2 | MIN dòng pha L2, I2 (A) | Current MAX / MIN | 2 | Float |
| 30112 | 0x70 | MIN Current I3 | MIN dòng pha L3, I3 (A) | Current MAX / MIN | 2 | Float |
| 30114 | 0x72 | MAX Frequency | Tần số MAX (Hz) | Frequency MAX / MIN | 2 | Float |
| 30116 | 0x74 | MIN Frequency | Tần số MIN (Hz) | Frequency MAX / MIN | 2 | Float |
| 30132 | 0x84 | Serial no (Data Structure: Hex) | Số serial 8 ký tự (chuỗi Hex) | Misc | — | Hex |
| 30134 | 0x86 | Existing MAX active power | Demand hiện tại MAX công suất tác dụng (kW) | Existing MAX / MIN | 2 | Float |
| 30136 | 0x88 | Existing MIN active power | Demand hiện tại MIN công suất tác dụng (kW) | Existing MAX / MIN | 2 | Float |
| 30138 | 0x8A | Existing MAX reactive power | Demand hiện tại MAX công suất phản kháng (kVAr) | Existing MAX / MIN | 2 | Float |
| 30140 | 0x8C | Existing MIN reactive power | Demand hiện tại MIN công suất phản kháng (kVAr) | Existing MAX / MIN | 2 | Float |
| 30142 | 0x8E | Existing MAX apparent power | Demand hiện tại MAX công suất biểu kiến (kVA) | Existing MAX / MIN | 2 | Float |
| 30144 | 0x90 | THD of 1st Phase Voltage | Hàm điều hòa toàn phần THD điện áp pha 1 (%) | THD | 2 | Float |
| 30146 | 0x92 | THD of 2nd Phase Voltage | THD điện áp pha 2 (%) | THD | 2 | Float |
| 30148 | 0x94 | THD of 3rd Phase Voltage | THD điện áp pha 3 (%) | THD | 2 | Float |
| 30150 | 0x96 | THD of Voltage V12 | THD điện áp dây V12 (%) | THD | 2 | Float |
| 30152 | 0x98 | THD of Voltage V23 | THD điện áp dây V23 (%) | THD | 2 | Float |
| 30154 | 0x9A | THD of Voltage V31 | THD điện áp dây V31 (%) | THD | 2 | Float |
| 30156 | 0x9C | THD of Current I1 | THD dòng pha L1, I1 (%) | THD | 2 | Float |
| 30158 | 0x9E | THD of Current I2 | THD dòng pha L2, I2 (%) | THD | 2 | Float |
| 30160 | 0xA0 | THD of Current I3 | THD dòng pha L3, I3 (%) | THD | 2 | Float |

## 2. Readable / Writable parameters — Holding Registers (4xxxx)

`Data Structure = Integer`; cột Range/Values liệt kê biên độ hoặc mã giá trị.

| Address (Dec) | Hex | Parameter | Description | Range / Values | Length (Reg) | Structure |
|--------------:|----:|---|---|---|---:|---|
| 40000 | 0x00 | Password | Mật khẩu vào menu cấu hình (0–9998) | Min value: 0  /  Max value: 9998 | 1 | Integer |
| 40001 | 0x01 | N/W selection | Chọn kiểu đấu nối lưới (3P-4W / 3P-3W / 1P2W) | 0x0000 = 3P-4W; 0x0001 = 3P-3W; 0x0002 = 1P2W-P1; 0x0003 = 1P2W-P2; 0x0004 = 1P2W-P3 | 1 | Integer |
| 40002 | 0x02 | CT Secondary (A) | Dòng thứ cấp CT: 1 A hoặc 5 A | Min value: 1  /  Max value: 5 | 1 | Integer |
| 40003 | 0x03 | CT primary (A) | Dòng sơ cấp CT (A), thay đổi theo thứ cấp CT | CT Sec = 1 A: Min 1, Max 10000;  CT Sec = 5 A: Min 5, Max 10000 | 1 | Integer |
| 40004 | 0x04 | PT Secondary (V) | Điện áp thứ cấp PT (V): 100–500 | Min value: 100  /  Max value: 500 | 1 | Integer |
| 40005 | 0x05 | PT primary (V) | Điện áp sơ cấp PT: 100 V – 500 kV; dài 2 thanh ghi | Min value: 100  /  Max value: 500 kV | 2 | Integer |
| 40007 | 0x07 | Slave id | Địa chỉ slave Modbus RTU (1–255) | Min value: 1  /  Max value: 255 | 1 | Integer |
| 40008 | 0x08 | Baud rate (bps) | Tốc độ truyền UART (baud, bps) | 0x0000 = 300; 0x0001 = 600; 0x0002 = 1200; 0x0003 = 2400; 0x0004 = 4800; 0x0005 = 9600; 0x0006 = 19200 | 1 | Integer |
| 40009 | 0x09 | Parity | Bit Parity (kiểm tra chẵn lẻ): None / Odd / Even | 0x0000 = None; 0x0001 = Odd; 0x0002 = Even | 1 | Integer |
| 40010 | 0x0A | Stop bit | Số bit dừng: 1 hoặc 2 | 0x0000 = 1 stop bit; 0x0001 = 2 stop bits | 1 | Integer |
| 40011 | 0x0B | Backlight OFF (sec.) | Thời gian tắt đèn nền màn hình (giây), 0–7200 | Min Value: 0  /  Max Value: 7200 | 1 | Integer |
| 40012 | 0x0C | Factory Default | Ghi 1 để khôi phục cấu hình mặc định nhà máy | Write 1 = Set to factory setting range | 1 | Integer |
| 40013 | 0x0D | Reset kWh | Ghi 1 để xóa tổng năng lượng tác dụng (kWh) | Write 1 = Reset total active energy | 1 | Integer |
| 40014 | 0x0E | Reset kVAh | Ghi 1 để xóa tổng năng lượng biểu kiến (kVAh) | Write 1 = Reset total apparent energy | 1 | Integer |
| 40015 | 0x0F | Reset kVArh | Ghi 1 để xóa tổng năng lượng phản kháng (kVArh) | Write 1 = Reset total reactive energy | 1 | Integer |
| 40016 | 0x10 | Auto mode sequence | Thứ tự hiển thị trang ở chế độ Auto (1–21) | Min value: 1  /  Max value: 21 | 1 | Integer |
| 40017 | 0x11 | Page address sequence 1 | Trang hiển thị thứ 1 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40018 | 0x12 | Page address sequence 2 | Trang hiển thị thứ 2 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40019 | 0x13 | Page address sequence 3 | Trang hiển thị thứ 3 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40020 | 0x14 | Page address sequence 4 | Trang hiển thị thứ 4 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40021 | 0x15 | Page address sequence 5 | Trang hiển thị thứ 5 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40022 | 0x16 | Page address sequence 6 | Trang hiển thị thứ 6 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40023 | 0x17 | Page address sequence 7 | Trang hiển thị thứ 7 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40024 | 0x18 | Page address sequence 8 | Trang hiển thị thứ 8 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40025 | 0x19 | Page address sequence 9 | Trang hiển thị thứ 9 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40026 | 0x1A | Page address sequence 10 | Trang hiển thị thứ 10 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40027 | 0x1B | Page address sequence 11 | Trang hiển thị thứ 11 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40028 | 0x1C | Page address sequence 12 | Trang hiển thị thứ 12 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40029 | 0x1D | Page address sequence 13 | Trang hiển thị thứ 13 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40030 | 0x1E | Page address sequence 14 | Trang hiển thị thứ 14 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40031 | 0x1F | Page address sequence 15 | Trang hiển thị thứ 15 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40032 | 0x20 | Page address sequence 16 | Trang hiển thị thứ 16 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40033 | 0x21 | Page address sequence 17 | Trang hiển thị thứ 17 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40034 | 0x22 | Demand Interval Method | Phương pháp tính demand: Sliding (trượt) / Fixed (cố định) | 0x0000 = Sliding; 0x0001 = Fixed | 1 | Integer |
| 40035 | 0x23 | Demand Interval Duration | Thời lượng chu kỳ demand (1–30) | Min Value: 1  /  Max Value: 30 | 1 | Integer |
| 40036 | 0x24 | Demand Interval Length (min) | Độ dài chu kỳ demand (phút, 1–30) | Min Value: 1  /  Max Value: 30 | 1 | Integer |
| 40037 | 0x25 | Reset MAX kW | Ghi 1 để xóa MAX công suất tác dụng | Write 1 = Reset MAX Active Power | 1 | Integer |
| 40038 | 0x26 | Reset MIN kW | Ghi 1 để xóa MIN (nhãn sổ tay: Reset MIN kW) | Write 1 = Reset MIN Reactive Power (as printed in manual) | 1 | Integer |
| 40039 | 0x27 | Reset MAX kVar | Ghi 1 để xóa MAX công suất phản kháng | Write 1 = Reset MAX Reactive Power | 1 | Integer |
| 40040 | 0x28 | Reset MIN kVar | Ghi 1 để xóa MIN công suất phản kháng | Write 1 = Reset MIN Reactive Power | 1 | Integer |
| 40041 | 0x29 | Reset MAX kVA | Ghi 1 để xóa MAX công suất biểu kiến | Write 1 = Reset MAX Apparent Power | 1 | Integer |
| 40042 | 0x2A | Reset MIN-MAX Parameter | Ghi 1 để xóa toàn bộ giá trị MIN-MAX | Write 1 = Reset MIN-MAX Value | 1 | Integer |
| 40054 | 0x36 | Page address sequence 18 | Trang hiển thị thứ 18 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40055 | 0x37 | Page address sequence 19 | Trang hiển thị thứ 19 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40056 | 0x38 | Page address sequence 20 | Trang hiển thị thứ 20 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40057 | 0x39 | Page address sequence 21 | Trang hiển thị thứ 21 trong chuỗi trang; giá trị 1–21 | Page No.: 1–21 (1 = First page; 21 = Last page) | 1 | Integer |
| 40070 | 0x46 | Change Endianess | Chọn thứ tự byte (endianness) của Float: LSRF / MSRF | 0x0000 = LSRF; 0x0001 = MSRF | 1 | Integer |

## 3. Notes & code tables

### 3.1 Công thức địa chỉ sóng hài riêng (individual Harmonic)

```
Address = 163 + [(Harmonic no − 2) × 2] + 60 × Constant Parameter
```
Ví dụ: sóng hài bậc 14 của Voltage V31 (Constant = 5): `163 + [(14−2)×2] + 60×5 = 487` → đọc tại địa chỉ **487**.

| Constant Parameter | Meaning | Constant Parameter | Meaning |
|---:|---|---:|---|
| 0 | Voltage V1N | 5 | Voltage V31 |
| 1 | Voltage V2N | 6 | Current I1 |
| 2 | Voltage V3N | 7 | Current I2 |
| 3 | Voltage V12 | 8 | Current I3 |
| 4 | Voltage V23 |  |  |

### 3.2 Baud rate — register 40008

| Value | Meaning (bps) |
|---|---|
| `0x0000` | 300 |
| `0x0001` | 600 |
| `0x0002` | 1200 |
| `0x0003` | 2400 |
| `0x0004` | 4800 |
| `0x0005` | 9600 |
| `0x0006` | 19200 |

### 3.3 Parity (40009), Stop bit (40010), Endianess (40070)

| Register | Value | Meaning |
|---|---|---|
| 40009 Parity | `0x0000` | None |
| 40009 Parity | `0x0001` | Odd |
| 40009 Parity | `0x0002` | Even |
| 40010 Stop bit | `0x0000` | 1 stop bit |
| 40010 Stop bit | `0x0001` | 2 stop bits |
| 40070 Endianess | `0x0000` | LSRF (LSB first) |
| 40070 Endianess | `0x0001` | MSRF (MSB first) |

### 3.4 Network selection (40001) / Demand Interval Method (40034)

| Register | Value | Meaning |
|---|---|---|
| 40001 N/W selection | `0x0000` | 3P-4W (3 phase 4 wire) |
| 40001 N/W selection | `0x0001` | 3P-3W (3 phase 3 wire) |
| 40001 N/W selection | `0x0002` | 1P2W-P1 (Phase 1) |
| 40001 N/W selection | `0x0003` | 1P2W-P2 (Phase 2) |
| 40001 N/W selection | `0x0004` | 1P2W-P3 (Phase 3) |
| 40034 Demand Interval Method | `0x0000` | Sliding |
| 40034 Demand Interval Method | `0x0001` | Fixed |

### 3.5 Ghi chú vận hành

- Lệnh reset (`40012`–`40015`, `40037`–`40042`): ghi giá trị **1** để thực hiện; đa số yêu cầu nhập password cấu hình trước.
- `40017`–`40033`, `40054`–`40057` (Page address sequence 1–21): giá trị = số trang hiển thị 1–21 (1 = trang đầu, 21 = trang cuối).
- `30132` Serial no: số serial 8 ký tự kiểu Hex; nhấn giữ phím A 10 giây để hiển thị trên 2 dòng dưới trong 10 giây.
- Mặc định nhà máy: Slave Id 1; Baud 9600; Parity None; Stop bit 1; Endianess MSRF; CT Secondary 5 A; PT Secondary 350 V; PT primary 350.
- Thông số kỹ thuật có thể thay đổi; tham khảo Selec Controls Pvt. Ltd. — www.selec.com.
