# Thực hành NT532 - Công nghệ Internet of Things hiện đại

Mã nguồn 6 bài thực hành của **Nhóm 10**, lớp NT532.R12, Trường Đại học Công nghệ Thông tin (UIT). Các bài đi từ Arduino và cảm biến, qua HTTP/MQTT và dashboard, tới hệ thống điểm danh bằng khuôn mặt.

| Thành viên | MSSV |
|---|---|
| Nguyễn Đăng Khoa | 23520747 |
| Lâm Hoàng Phước | 22521153 |
| Võ Tấn Tài | 22521288 |

Giảng viên hướng dẫn: Phan Trung Phát

## Các bài lab

| Lab | Nội dung | Thiết bị và công nghệ | Hướng dẫn |
|---|---|---|---|
| [1](LAB1/) | Làm quen Arduino: LED, nút bấm, LED 7 đoạn, LCD | Arduino Uno | [Xem bên dưới](#lab-1) |
| [2](LAB2/) | Cửa tự động, đo mức nước, giám sát nhịp tim | Arduino Uno, HC-SR04, Pulse Sensor | [README](LAB2/README.md) |
| [3](LAB3/) | HTTP và MQTT: trò chơi nhớ số, đèn đường cấu hình từ xa, giám sát nhiệt độ và độ ẩm | ESP32 (có thêm bản ESP8266), Raspberry Pi, Mosquitto, Python | [README](LAB3/README.md), [bản ESP8266](LAB3/esp8266/README.md) |
| [4](LAB4/) | Dashboard IoT chạy local, điều khiển LED, lưu và tải log | 2 ESP32, Raspberry Pi, ThingsBoard CE, Docker | [README](LAB4/README.md) |
| [5](LAB5/) | Nhận diện khuôn mặt, Pi gửi ảnh qua HTTP | Raspberry Pi, MTCNN, FaceNet, SVM, Flask | [README](LAB5/README.md) |
| [6](LAB6/) | Điểm danh bằng khuôn mặt theo phòng | Raspberry Pi, Kafka, FaceNet, ThingsBoard | [README](LAB6/README.md) |

Lab 6 ghép lại hai bài trước: nhận diện khuôn mặt của Lab 5 và ThingsBoard của Lab 4, nối với nhau bằng Kafka.

```
Raspberry Pi ──ảnh──► Kafka ──► server FaceNet (laptop) ──MQTT──► ThingsBoard
     ▲                                   │
     └────────── kết quả qua Kafka ──────┘
```

## Lab 1

Lab 1 không có README riêng. Mở file trong thư mục `LAB1/BaiX/` bằng Arduino IDE. Chân nối nằm ở đầu mỗi file.

| Bài | Nội dung |
|---|---|
| [Bài 1](LAB1/Bai1/Bai1.ino) | Đếm nhị phân bằng 4 LED, có nút đổi chiều đếm |
| [Bài 2](LAB1/Bai2/Bai2.ino) | Dãy 10 LED theo biến trở, 3 chế độ hiển thị |
| [Bài 3](LAB1/Bai3/Bai3.ino) | Trò chơi ghi nhớ dãy số trên LCD |
| [Bài 4](LAB1/Bai4/Bai4.ino) | Hiện mã số sinh viên trên LED 7 đoạn |
| [Bài 5](LAB1/Bai5/Bai5.ino) | Khóa số điện tử |
| [Bài 6](LAB1/Bai6/Bai6.ino) | Mô phỏng thang máy 4 tầng |
| Làm thêm | Phát video Bad Apple trên [OLED](LAB1/BadApple/) và [Nokia 5110](LAB1/BadApple_Nokia5110/) |

## Bắt đầu

```bash
git clone https://github.com/Khoand-ed/Arduino_Lab_NT532.git
```

| Lab | Cần cài |
|---|---|
| 1, 2 | Arduino IDE, thư viện `LiquidCrystal_I2C` |
| 3 | Arduino IDE với board ESP32, Python 3; Mosquitto trên Raspberry Pi |
| 4 | Như Lab 3, thêm Docker Desktop |
| 5 | Python 3.10 trên laptop, Raspberry Pi có camera |
| 6 | Python 3.10, Docker Desktop, ThingsBoard của Lab 4 |

Sau đó làm theo README của từng lab.

## Lưu ý

- **Đổi địa chỉ IP và Wi-Fi.** Tên Wi-Fi, IP laptop và IP Raspberry Pi trong code là của mạng nhóm đã dùng.
- **Model và ảnh khuôn mặt không có trong repo.** Muốn chạy Lab 5 và Lab 6 phải tải model FaceNet (link trong [README Lab 5](LAB5/README.md)), chụp ảnh và huấn luyện lại.
- **Mật khẩu và token trong `config.json` là công khai**, chỉ dùng cho ThingsBoard chạy trên máy cá nhân. Đổi chúng trước khi mở hệ thống ra ngoài mạng nội bộ.
