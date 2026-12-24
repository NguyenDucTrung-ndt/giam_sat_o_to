# Hệ thống mô phỏng trao đổi thông tin giữa Ô tô (Client) và Trung tâm giám sát (Server)

Phiên bản **gộp 1 file Python duy nhất**: [`car_monitoring_system.py`](./car_monitoring_system.py) (chỉ dùng **Python 3.11+ thư viện chuẩn** + **SQLite**, giao diện Dashboard HTML/SSE đã nhúng sẵn bên trong, **không cần `pip install`**).

Slide trình bày (7 slide, 16:9): [`slides_giam_sat_o_to.pptx`](./slides_giam_sat_o_to.pptx).

---

## 1. Các cơ chế đã triển khai

| Yêu cầu | Cơ chế | Cổng mặc định |
|---|---|---:|
| **2a. IPC** | TCP gửi yêu cầu bảo dưỡng & nhận xác nhận ACK (lưu ticket SQLite) | `9001` |
| **2a. IPC** | UDP gửi dữ liệu cảm biến không kết nối | `9002` |
| **2b. RPC** | XML-RPC tính tốc độ TB, mức tiêu thụ nhiên liệu, thời gian dự kiến | `9003` |
| **2c. Hướng thông điệp** | Direct tạm thời (mất tin nếu bên nhận offline) | `9004` |
| **2c. Hướng thông điệp** | Persistent Queue bền vững (SQLite FIFO, giao lại khi reconnect) | `9004` |
| **2c. Hướng thông điệp** | Publish–Subscribe (phát cảnh báo tới nhiều subscriber theo topic/wildcard `alerts.*`) | `9004` |
| **2d. Hướng dòng** | Stream TCP truyền dữ liệu liên tục | `9005` |
| **Hiển thị Realtime** | Web Dashboard (HTTP + Server-Sent Events, Canvas thuần chạy offline) | `8080` |

---

## 2. Yêu cầu môi trường

- **Python 3.11+** (kiểm tra bằng `python --version`).
- Không cần cài thêm thư viện ngoài.

---

## 3. Hướng dẫn chạy nhanh

Mở terminal tại thư mục `D:\Code\car-monitoring-system`:

```powershell
cd D:\Code\car-monitoring-system
```

### Cách 1: Chạy demo tự động Kịch bản 1 & 2 (một lệnh)
```powershell
python car_monitoring_system.py
# Hoặc chỉ định rõ:
python car_monitoring_system.py demo --scenario 1      # Tất cả thành phần cùng online
python car_monitoring_system.py demo --scenario 2      # Bên nhận offline rồi kết nối lại
python car_monitoring_system.py demo --scenario both   # Cả hai kịch bản
```

### Cách 2: Chạy demo Live kèm Web Dashboard thời gian thực
```powershell
python car_monitoring_system.py demo --scenario live
```
Sau đó mở trình duyệt tại: **http://127.0.0.1:8080** (nhấn `Ctrl+C` trong terminal để dừng).

### Cách 3: Chạy kiểm thử tự động & benchmark hiệu năng (Bước 3)
```powershell
python car_monitoring_system.py test      # Chạy 3 bộ unittest (Kịch bản 1, 2, restart DB)
python car_monitoring_system.py bench     # Đo độ trễ & tỉ lệ giao nhận của 7 cơ chế
```

### Cách 4: Chạy tách rời nhiều cửa sổ terminal (demo từng tiến trình)
```powershell
# Terminal 1: Trung tâm giám sát + Dashboard
python car_monitoring_system.py server --console-log

# Terminal 2: Bộ nhận Direct (tạm thời) + Queue consumer (bền vững)
python car_monitoring_system.py receiver --id dispatcher-1 --queue maintenance-q

# Terminal 3: Subscriber nhận mọi cảnh báo
python car_monitoring_system.py subscriber --id DashboardAlert --topics "alerts.*"

# Terminal 4: Xe CAR-01 truyền dòng liên tục + gửi TCP + gọi RPC
python car_monitoring_system.py car --car-id CAR-01 --mode stream
```

Gửi lẻ từng loại bản tin từ terminal bất kỳ:
```powershell
python car_monitoring_system.py car --car-id CAR-01 --mode tcp --message "Kiem tra phanh"
python car_monitoring_system.py car --car-id CAR-01 --mode udp
python car_monitoring_system.py car --car-id CAR-01 --mode rpc --distance 150 --fuel-used 11.2
python car_monitoring_system.py car --car-id CAR-01 --mode direct --target dispatcher-1 --message "Can ho tro gap"
python car_monitoring_system.py car --car-id CAR-01 --mode queue --target maintenance-q --message "Bao duong dinh ky"
python car_monitoring_system.py car --car-id CAR-01 --mode publish --topic alerts.overheat --message "Dong co qua nhiet!"
```

---

## 4. Kết quả thực nghiệm & Benchmark (Bước 3)

### Kiểm thử chức năng (`python car_monitoring_system.py test`)
- **3/3 đạt (`OK` trong `1.917s`)**:
  1. `test_scenario_1_all_components_online`: Xác nhận TCP, UDP, XML-RPC, Direct, Queue, Pub/Sub fan-out, Stream TCP và Dashboard API cùng hoạt động ổn định.
  2. `test_scenario_2_offline_and_reconnect`: Khi bên nhận offline → Direct bị bỏ qua (`DROPPED_OFFLINE`), Persistent Queue lưu đủ 3 tin vào SQLite và giao đúng FIFO khi reconnect, Pub/Sub bỏ lỡ tin cũ và chỉ nhận tin mới sau reconnect.
  3. `test_persistent_queue_survives_server_restart`: Tin trong SQLite không mất khi tắt/khởi động lại server.

### Đo hiệu năng (`python car_monitoring_system.py bench`, 40 lần/cơ chế, `127.0.0.1`)
Tất cả cơ chế đạt tỉ lệ giao nhận online **40/40 (100%)**:

| Cơ chế | Trung bình (ms) | P95 (ms) | Min (ms) | Max (ms) |
|---|---:|---:|---:|---:|
| TCP Maintenance (RTT + ACK) | 12.060 | 17.998 | 3.290 | 21.023 |
| UDP Sensor (send-only) | 0.090 | 0.215 | 0.028 | 0.274 |
| XML-RPC (RTT) | 1.242 | 1.525 | 0.981 | 1.630 |
| Direct Transient (online RTT) | 0.212 | 0.237 | 0.156 | 0.843 |
| Persistent Queue (SQLite + push) | 6.515 | 7.670 | 3.168 | 8.153 |
| Pub/Sub (2 subs RTT) | 0.283 | 0.438 | 0.210 | 0.452 |
| Stream TCP (persistent write) | 0.090 | 0.198 | 0.037 | 0.219 |

### Nhận xét so sánh nhanh
- **Độ trễ thấp nhất**: UDP (`0.090 ms`) và Stream TCP (`0.090 ms`) — tối ưu cho truyền dữ liệu cảm biến tần suất cao.
- **Độ tin cậy cao nhất**: Persistent Queue (SQLite + ACK) và TCP Maintenance (ACK + lưu ticket), đổi lại tốn chi phí ghi đĩa (`6.5–12.1 ms`).
- **Tách rời tiến trình**: Pub/Sub (`0.283 ms`) phù hợp cảnh báo đồng thời 1–N; XML-RPC (`1.242 ms`) phù hợp gọi hàm tính toán đồng bộ cần kết quả trả về ngay; Direct (`0.212 ms`) nhanh nhưng mất tin nếu bên nhận offline.
