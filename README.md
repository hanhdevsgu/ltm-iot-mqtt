# Hệ thống IoT MQTT — Mosquitto, Wokwi ESP32, Web & Java Broker

Hướng dẫn chạy đầy đủ **2 phần từ A–Z** theo đúng tiến trình bài giảng:
- **Phần 1:** Dùng **Mosquitto** làm MQTT Broker kết nối với CLI (`mosquitto_pub`/`mosquitto_sub`), mạch **Wokwi ESP32 (DHT22 + LED)**, **Java Client**, và **Web Dashboard**.
- **Phần 2:** Tự viết **Java MQTT Broker (`MiniBroker`)** để thay thế hoàn toàn Mosquitto.

---

## 1. Cấu trúc thư mục

| Thư mục / File | Mô tả |
|---|---|
| `esp32/esp32/src/main.cpp` | Firmware ESP32 đọc DHT22, điều khiển LED theo ngưỡng (`temperature >= threshold`), gửi JSON lên `esp32/dht22/data`, nhận ngưỡng từ `esp32/threshold/set` |
| `esp32/esp32/diagram.json` | Sơ đồ mạch Wokwi (ESP32 + DHT22 chân `15` + LED chân `2`) |
| `esp32/esp32/mosquitto.conf` | Cấu hình Mosquitto mở cổng TCP `1883` và WebSocket `9001` |
| `esp32/esp32/wokwi.toml` | Trỏ Wokwi tới firmware build bởi PlatformIO (`.pio/build/esp32dev/firmware.bin`) |
| `IOT/IOT/pom.xml` | Cấu hình Maven tải thư viện **Eclipse Paho (`1.2.5`)**, **Moquette (`0.17`)** & **MySQL Connector/J (`9.1.0`)** |
| `IOT/IOT/MiniBroker.java` | MQTT Broker viết bằng Java dùng **Moquette** (TCP `1883`, WebSocket `9001`, QoS 0/1/2, Retain, LWT, Auth) tích hợp lưu trữ **MySQL** và khôi phục Retained Message |
| `IOT/IOT/MqttDatabase.java` | Tầng truy cập **MySQL (XAMPP)** dùng **HikariCP Connection Pool** & JDBC Transaction (5 bảng + 2 View thống kê) |
| `IOT/IOT/schema.sql` | Lược đồ cơ sở dữ liệu MySQL `iot_mqtt` (`devices`, `telemetry_readings`, `threshold_history`, `mqtt_raw_logs`, `retained_messages` + 2 View) |
| `IOT/IOT/db.properties.example` | Mẫu cấu hình kết nối MySQL (`localhost:3306/iot_mqtt`, mặc định user `root` cho XAMPP) |
| `IOT/IOT/PublisherCli.java` | Java CLI Client dùng **Eclipse Paho (`MqttClient`)** gửi ngưỡng nhiệt độ (`esp32/threshold/set`) |
| `IOT/IOT/SubscriberWeb.java` | Java MQTT Subscriber (**Eclipse Paho**) + HTTP Server (`http://localhost:8080`) hiển thị biểu đồ, lịch sử và form đặt ngưỡng |

---

## 2. Yêu cầu môi trường & Chuẩn bị

1. **JDK** (đã có OpenJDK 25) & **Eclipse Mosquitto** (`winget install -e --id EclipseFoundation.Mosquitto`).
2. **PlatformIO CLI** (`pip install -U platformio`) & Extension **Wokwi Simulator** (`wokwi.wokwi-vscode`) trong Antigravity IDE / VS Code.
3. **Tắt service Mosquitto chạy ngầm của Windows** (làm 1 lần để tránh đụng cổng `1883`):
   ```powershell
   Start-Process powershell -Verb RunAs -ArgumentList "-NoProfile -Command Stop-Service mosquitto; Set-Service mosquitto -StartupType Manual"
   ```
4. **Biên dịch sẵn code Java (Maven) & Firmware ESP32** (chỉ cần chạy lại nếu có sửa code):
   ```powershell
   # Biên dịch Java + tải thư viện Eclipse Paho & Moquette vào lib/
   cd "c:\Users\Lenovo\Desktop\tong hop\ltm\IOT-FULL\IOT\IOT"
   mvn compile

   # Build firmware ESP32
   cd "c:\Users\Lenovo\Desktop\tong hop\ltm\IOT-FULL\esp32\esp32"
   pio run
   ```

---

## PHẦN 1: Chạy hệ thống với Mosquitto Broker

### Bước 1.1 — Khởi động Mosquitto Broker (Terminal 1)
```powershell
cd "c:\Users\Lenovo\Desktop\tong hop\ltm\IOT-FULL\esp32\esp32"
mosquitto -c mosquitto.conf -v
```
> Thành công khi thấy: `Opening ipv4 listen socket on port 1883` và `port 9001`.

### Bước 1.2 — Test Pub/Sub cơ bản bằng CLI (Terminal 2 & 3)
- **Terminal 2 (Subscriber — lắng nghe toàn bộ topic `esp32/`):**
  ```powershell
  mosquitto_sub -h localhost -t "esp32/#" -v
  ```
- **Terminal 3 (Publisher — gửi thử bản tin):**
  ```powershell
  mosquitto_pub -h localhost -t "esp32/test" -m "Hello MQTT"
  ```
  → Terminal 2 hiện `esp32/test Hello MQTT`.

### Bước 1.3 — Chạy mô phỏng Wokwi ESP32
1. Mở thư mục `c:\Users\Lenovo\Desktop\tong hop\ltm\IOT-FULL\esp32\esp32` trong **Antigravity IDE / VS Code**.
2. Nhấn **`Ctrl + Shift + P`** → gõ **`Wokwi: Start Simulator`** → **Enter** *(nếu hỏi Wokwi Private Gateway, chọn bật để `host.wokwi.internal:1883` nối về máy thật)*.
3. Serial Monitor in `Da PUB du lieu len MQTT!` kèm JSON mỗi 2 giây; Terminal 2 (`mosquitto_sub`) tự động nhận được dữ liệu.
4. Test điều khiển LED từ Terminal 3:
   ```powershell
   mosquitto_pub -h localhost -t "esp32/threshold/set" -m "20"
   ```
   → Nhiệt độ mặc định `24°C >= 20°C` nên **LED đỏ trên Wokwi bật sáng**.

### Bước 1.4 — Chạy Java Client & Web Dashboard (Terminal 4)
```powershell
cd "c:\Users\Lenovo\Desktop\tong hop\ltm\IOT-FULL\IOT\IOT"

# 1. Gửi ngưỡng bằng Java CLI Client (đặt ngưỡng 30 -> LED tắt)
java -cp "target/classes;lib/*" PublisherCli 30

# 2. Chạy Web Monitor + MQTT Client
java -cp "target/classes;lib/*" SubscriberWeb
```
Mở trình duyệt vào **`http://localhost:8080`**:
- Xem nhiệt độ, độ ẩm, ngưỡng hiện tại, trạng thái LED thật, biểu đồ real-time và bảng lịch sử.
- Nhập ngưỡng mới (ví dụ `20`) vào ô **Đặt ngưỡng nhiệt độ** → bấm **Gửi** → LED trên Wokwi bật sáng lại.

---

## PHẦN 2: Thay thế Mosquitto bằng Java Broker (`MiniBroker`)

Mục tiêu: Chứng minh **Java Broker tự viết** thay thế hoàn toàn Mosquitto mà tất cả các thành phần (Wokwi, Web, CLI, Java Client) vẫn chạy bình thường.

### Bước 2.1 — Tắt Mosquitto, bật `MiniBroker`
1. Qua **Terminal 1** (đang chạy `mosquitto`), bấm **`Ctrl + C`** để dừng Mosquitto.
2. Cũng tại **Terminal 1**, chạy `MiniBroker`:
   ```powershell
   cd "c:\Users\Lenovo\Desktop\tong hop\ltm\IOT-FULL\IOT\IOT"
   java -cp "target/classes;lib/*" MiniBroker
   ```
   *(Tùy chọn nếu muốn test xác thực username/password: `java -cp "target/classes;lib/*" MiniBroker 1883 --auth user1:123456`)*

### Bước 2.2 — Kiểm tra toàn bộ hệ thống chạy qua `MiniBroker`
- **Wokwi ESP32:** Tự reconnect sau ~5 giây và tiếp tục `PUBLISH` lên `MiniBroker`.
- **Web (`http://localhost:8080`):** Tự reconnect khi gửi ngưỡng mới từ giao diện web.
- **CLI (`Terminal 2 & 3`):** Chạy lại `mosquitto_sub -h localhost -t "esp32/#" -v` và `mosquitto_pub -h localhost -t "esp32/threshold/set" -m "25"` (hoặc `java PublisherCli 25`) để thấy `MiniBroker` định tuyến gói tin y hệt Mosquitto.

---

## 3. Lỗi thường gặp & Cách xử lý nhanh

| Triệu chứng | Nguyên nhân | Cách khắc phục |
|---|---|---|
| `Address already in use` / không mở được cổng `1883` | Service `mosquitto` của Windows đang chạy ngầm hoặc còn Broker cũ | Chạy lệnh `Stop-Service mosquitto` bằng quyền Admin hoặc tắt terminal đang chạy Broker kia |
| `mosquitto` / `mosquitto_sub` báo `CommandNotFoundException` | Terminal mở trước khi cài đặt | Mở tab PowerShell mới (đã cấu hình tự nạp `PATH` trong `$PROFILE`) |
| Wokwi báo `DNS THAT BAI` với `host.wokwi.internal` | Chưa bật Wokwi Private Gateway hoặc dùng Wokwi Web | Chạy Wokwi trong IDE có Private Gateway, hoặc đổi `mqtt_server` trong `main.cpp` sang host `ngrok tcp 1883` rồi chạy `pio run` |
| Sửa `main.cpp` nhưng Wokwi vẫn chạy code cũ | Chưa build lại firmware | Chạy `pio run` trong `esp32/esp32` rồi restart mô phỏng Wokwi |
| `MiniBroker` báo `Khong ket noi duoc MySQL tai localhost:3306/iot_mqtt` | Chưa bật MySQL trong XAMPP hoặc sai thông tin đăng nhập | Mở **XAMPP Control Panel** bấm **Start** tại dòng **MySQL**, hoặc cấu hình thông tin vào `IOT/IOT/db.properties` |

---

## 4. Lưu trữ MySQL (XAMPP) & Truy vấn Báo cáo (`MiniBroker --report`)

1. Bật **MySQL** trong **XAMPP Control Panel** (cổng mặc định `3306`, tài khoản `root`, mật khẩu rỗng). Khi `MiniBroker` khởi động, lớp `MqttDatabase` sẽ tự động tạo database `iot_mqtt`, 5 bảng chuẩn hóa (`devices`, `telemetry_readings`, `threshold_history`, `mqtt_raw_logs`, `retained_messages`), 2 View báo cáo (`v_latest_device_status`, `v_hourly_sensor_report`) và tự động khôi phục các bản tin Retained gần nhất lên Broker.
2. Xem nhanh báo cáo thống kê dữ liệu cảm biến và lịch sử đổi ngưỡng trực tiếp từ MySQL:
   ```powershell
   cd "IOT/IOT"
   java -cp "target/classes;lib/*" MiniBroker --report
   ```