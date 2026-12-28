# Lab 6 - Điểm danh bằng khuôn mặt qua Kafka

NT532.R12 - Nhóm 10. Hệ thống ghép Lab 5 (nhận diện khuôn mặt FaceNet) và Lab 4 (ThingsBoard) bằng Apache Kafka.

```
Pi 1 (USB cam, B1.02) ─┐                                             ┌─ MQTT ─► ThingsBoard
                       ├─► send_image ─► kafka_server.py (laptop) ───┤          (bảng điểm danh)
Pi 2 (USB cam, B1.04) ─┘     Kafka        MTCNN + FaceNet + SVM      └─► receive_result ─► đúng Pi đã gửi
```

| Yêu cầu của đề | Cách làm | File |
|---|---|---|
| 1. Thu ảnh, train lại, độ chính xác > 60% | Chụp bằng USB camera, căn mặt, tăng cường ảnh, train SVM trên đặc trưng FaceNet | `raspberry/capture.py`, `source/src/{align_dataset_mtcnn,augment,classifier,evaluate}.py` |
| 2. Client và server giao tiếp qua Kafka, Pi hiện kết quả | Pi gửi ảnh vào `send_image`, đọc kết quả từ `receive_result` | `raspberry/kafka_client.py`, `source/src/kafka_server.py` |
| 3. Lưu Timestamp (h:m:s d/m/y), Room ID, Student Name | Mỗi phòng là một device ThingsBoard, có dashboard lọc và tải CSV/Excel | `source/src/attendance.py`, `thingsboard/` |
| Mục C.2: chạy thử Kafka | Mã mẫu của đề, chạy với Docker Compose đã sửa | `server/`, `sources-lab6/` |

FaceNet giữ nguyên trọng số có sẵn. Phần được "huấn luyện lại" là bộ phân loại SVM, giống Lab 5.

## 1. Chuẩn bị laptop

Cần Docker Desktop, [uv](https://docs.astral.sh/uv/) và hai file model FaceNet của Lab 5 trong `source/Models/`. Các lệnh dưới đây chạy bằng PowerShell trong thư mục `LAB6`.

**1.1. Địa chỉ IP.** Laptop và hai Pi phải cùng mạng. Xem IPv4 bằng `ipconfig`, rồi:

```powershell
Copy-Item server/.env.example server/.env
notepad server/.env
```

Sửa `KAFKA_HOST` thành IP đó. Kafka gửi địa chỉ này cho Pi, nên **mỗi lần đổi mạng phải sửa lại** và chạy lại bước 1.2.

**1.2. Kafka và ZooKeeper:**

```powershell
docker compose -f server/docker-compose.yml up -d
```

**1.3. Tường lửa** (PowerShell quyền Administrator, một lần). Quy tắc này chỉ cho máy trong cùng mạng con:

```powershell
New-NetFirewallRule -DisplayName "Lab6 Kafka 9092" -Direction Inbound -Protocol TCP -LocalPort 9092 -RemoteAddress LocalSubnet -Action Allow
```

Kafka ở đây không có mật khẩu và ảnh khuôn mặt đi qua mạng không mã hóa. Chỉ dùng trong mạng của nhóm.

**1.4. Python:**

```powershell
uv venv --python 3.10 source/.venv
uv pip install --python source/.venv/Scripts/python.exe -r source/requirements.txt
```

**1.5. ThingsBoard** (dùng lại của Lab 4, chờ khoảng 1 phút sau lệnh đầu):

```powershell
docker compose -f ../LAB4/server/docker-compose.yml up -d
source/.venv/Scripts/python.exe thingsboard/provision.py
```

Script in ra link dashboard. Tài khoản nằm trong `config.json`. Script không thay đổi gì của Lab 4.

## 2. Chạy thử Kafka với mã mẫu (mục C.2)

Sửa IP trong `sources-lab6/sources-lab6/config.py`. Mở hai terminal, chạy file nhận trước:

```powershell
source/.venv/Scripts/python.exe sources-lab6/sources-lab6/test_receive.py
```

```powershell
source/.venv/Scripts/python.exe sources-lab6/sources-lab6/test_send.py
```

Lần đầu topic `TEST` mới được tạo nên tin đầu có thể không hiện, chạy `test_send.py` lần nữa. `recognize.py` và `send_image.py` chạy tương tự. **Tắt hai file này trước khi chạy hệ thống thật**, vì chúng dùng chung topic.

Xem danh sách topic (thay IP):

```powershell
docker exec kafka /opt/bitnami/kafka/bin/kafka-topics.sh --list --bootstrap-server 192.168.1.146:9092
```

Khác với `docker-compose.yml` của đề: Docker Hub không còn tag nào cho `bitnami/kafka` và `bitnami/zookeeper` nên nhóm dùng `bitnamilegacy` bản 3.9 (Kafka 4.x đã bỏ ZooKeeper). `kafka-init` tạo sẵn topic, trong đó `send_image` có 3 partition.

## 3. Dữ liệu và huấn luyện (yêu cầu 1)

Dữ liệu hiện có: `dangkhoa` 45 ảnh, `hoangphuoc` 13, `tantai` 12. Ảnh và model không đưa lên GitHub. Chụp thêm trên Pi:

```bash
python3 capture.py --name hoangphuoc
```

Chép ảnh vào `source/Dataset/raw/<nhãn>/`, rồi chạy trong thư mục `source`:

```powershell
.venv/Scripts/python.exe src/align_dataset_mtcnn.py Dataset/raw Dataset/processed --image_size 160 --margin 32 --random_order --gpu_memory_fraction 0.25
```

```powershell
.venv/Scripts/python.exe src/augment.py Dataset/processed Dataset/processed_aug --per_image 5 --seed 666
```

```powershell
.venv/Scripts/python.exe src/classifier.py TRAIN Dataset/processed_aug Models/20180402-114759.pb Models/facemodel.pkl --batch_size 100
```

```powershell
.venv/Scripts/python.exe src/evaluate.py Dataset/processed Models/20180402-114759.pb --repeats 5 --csv results/eval.csv
```

```powershell
.venv/Scripts/python.exe src/evaluate_unknown.py Dataset/processed_aug
```

**Độ chính xác** (24/12/2026, 5 lần chia 44 ảnh train / 19 ảnh test, ảnh test không dùng để train):

| | Đoán đúng người | Đúng và đạt ngưỡng 0,7 |
|---|---|---|
| Không tăng cường | 100% | 93,7% |
| Có tăng cường | 100% | 97,9% |

Đọc kết quả này cẩn thận: tập test nhỏ và nhiều ảnh chụp trong cùng một buổi nên khá giống ảnh train. Kết quả với camera thật có thể thấp hơn.

**Người lạ.** SVM chỉ biết 3 người nên luôn chọn một trong ba, kể cả với người lạ. Vì vậy server thêm điều kiện: khoảng cách đặc trưng FaceNet tới ảnh train gần nhất phải ≤ 0,85. Đo bằng cách lần lượt bỏ một thành viên khỏi tập train và coi người đó là người lạ:

| Khoảng cách tối đa | Ảnh người lạ bị nhận nhầm | Ảnh thành viên được nhận đúng |
|---|---|---|
| không dùng | 65,1% | 97,9% |
| 0,90 | 15,9% | 97,9% |
| **0,85** | **6,3%** | **96,3%** |
| 0,80 | 4,8% | 95,8% |

Điều kiện này giảm nhưng không loại hết nhận nhầm, và mức độ khác nhau theo từng người. Ví dụ khi chạy cả luồng trên ảnh gốc với `tantai` làm người lạ, số ảnh bị nhận nhầm giảm từ 10/12 xuống 3/12. Khi demo nên thử với người ngoài nhóm và chỉnh `--max-distance` theo số `kc` trong log server.

## 4. Chạy hệ thống

**4.1. Server trên laptop** (nạp model mất khoảng 30 giây tới 1 phút, chờ dòng `Được giao partition`):

```powershell
source/.venv/Scripts/python.exe source/src/kafka_server.py
```

**4.2. Cài đặt trên mỗi Pi** (một lần). Chép `raspberry/kafka_client.py` và `raspberry/pi_client.py` vào cùng một thư mục, rồi:

```bash
sudo apt install -y python3-opencv python3-numpy python3-requests python3-venv v4l-utils
python3 -m venv --system-site-packages ~/lab6-venv
~/lab6-venv/bin/pip install kafka-python==3.0.13
timedatectl    # cần "System clock synchronized: yes"
```

**4.3. Chạy trên Pi 1 và Pi 2** (thay IP laptop):

```bash
~/lab6-venv/bin/python kafka_client.py --broker 192.168.1.146:9092 --client-id pi-01 --room B1.02
```

```bash
~/lab6-venv/bin/python kafka_client.py --broker 192.168.1.146:9092 --client-id pi-02 --room B1.04
```

Bấm `q` hoặc Ctrl+C để dừng, client in bảng thống kê thời gian và lưu CSV. Qua SSH thì client tự chạy không cửa sổ. Không có camera vẫn thử được bằng `--images <thư mục ảnh>`, kể cả trên laptop.

Trên màn hình Pi: khung **xanh** là đã điểm danh, **cam** là đang xác nhận, **đỏ** là Unknown. OpenCV không vẽ được tiếng Việt có dấu nên tên trên khung hình là không dấu; terminal và ThingsBoard có đủ dấu.

## 5. Cách hệ thống hoạt động

**Tin nhắn Kafka**

| Topic | Key | Nội dung |
|---|---|---|
| `send_image` | `room_id` | Ảnh JPEG; header `request_id`, `client_id`, `room_id`, `captured_at` |
| `receive_result` | `client_id` | JSON: danh sách khuôn mặt (tên, MSSV, xác suất, khoảng cách, khung, trạng thái điểm danh), thời gian xử lý |

- Mọi Pi đều đọc `receive_result`, nhưng chỉ giữ tin có `client_id` của mình.
- Key là `room_id` nên ảnh của một phòng luôn vào cùng partition và được xử lý đúng thứ tự.
- Chạy thêm `kafka_server.py` ở terminal khác thì Kafka tự chia phòng cho các server.

**Quy tắc điểm danh** (sửa trong `config.json`)

- Cần nhận ra cùng một người trong 2 ảnh, trong vòng 10 giây (`confirm_frames`, `confirm_window_s`).
- Mỗi người ghi một lần mỗi 5 phút cho mỗi phòng (`cooldown_s`). Khởi động lại server không làm ghi trùng.
- Không lưu Unknown.
- Giờ điểm danh là giờ Pi chụp ảnh. Nếu đồng hồ Pi lệch quá 30 giây, server cảnh báo và dùng giờ Kafka nhận ảnh.
- Mỗi lần điểm danh cũng được lưu trên laptop: `source/results/attendance_<ngày>.csv`.

Thêm phòng hoặc sinh viên: sửa `rooms` hoặc `students` trong `config.json`, chạy lại `thingsboard/provision.py` (nếu thêm phòng) và khởi động lại server.

## 6. Kết quả kiểm thử

### 6.1. Chạy thật với Raspberry Pi (28/12/2026)

Một Pi (`pi-01`) với camera, đặt tại phòng E3.1; server, Kafka và ThingsBoard chạy trên laptop. **Chưa có dữ liệu từ Pi thứ hai**, nên việc hai Pi thật chạy cùng lúc ở hai phòng chưa được kiểm chứng (mới thử bằng client giả lập ở mục 6.2).

Các lượt điểm danh được ghi, lấy từ `source/results/attendance_20261228.csv`:

| Thời gian | Room ID | Sinh viên | Độ tin cậy |
|---|---|---|---|
| 14:51:03 | E3.1 | Lâm Hoàng Phước | 0,75 |
| 14:58:12 | E3.1 | Nguyễn Đăng Khoa | 0,90 |
| 15:00:38 | E3.1 | Võ Tấn Tài | 0,98 |
| 15:03:55 | E3.1 | Nguyễn Đăng Khoa | 0,73 |
| 15:12:12 | E3.1 | Nguyễn Đăng Khoa | 0,89 |
| 15:12:42 | E3.1 | Võ Tấn Tài | 0,97 |

- Cả 3 thành viên đều được nhận ra và ghi điểm danh. Bốn lượt đầu đã được đối chiếu là có trên ThingsBoard.
- Quy tắc 5 phút hoạt động đúng: Tài đứng lại trước camera lúc 15:04-15:05 thì chỉ báo "đã điểm danh", không ghi thêm.
- Từ 14:58 đến 15:05, 84 trên 178 lượt phát hiện khuôn mặt ra `Unknown`. Không ghi lại lúc đó ai đứng trước camera, nên con số này không phải tỷ lệ nhận sai, và chưa đo được độ chính xác với camera thật.
- Thêm phòng mới mà không khởi động lại server thì ảnh vẫn được nhận diện nhưng không ghi điểm danh, vì server chỉ đọc `config.json` lúc khởi động.

### 6.2. Client giả lập (24/12/2026)

Chạy trên laptop, client đọc ảnh từ thư mục thay cho camera.

| Tình huống | Kết quả |
|---|---|
| 2 client, 2 phòng cùng lúc | Mỗi client chỉ nhận kết quả của mình, mỗi người ghi 1 lần |
| 2 server cùng chạy | Server này nhận phòng B1.04, server kia nhận B1.02 |
| Tắt đột ngột 1 server | Server còn lại nhận phòng đó sau khoảng 15 giây, không ghi trùng |
| Server tắt khi client vẫn gửi | Server chạy lại thì xử lý ảnh còn trên Kafka, ghi đúng giờ chụp |
| Khởi động lại Kafka | Server và client tự nối lại |
| Tắt ThingsBoard | Client vẫn nhận kết quả, lượt điểm danh được gửi bù khi ThingsBoard chạy lại |
| Hai người trong một ảnh | Điểm danh cả hai |
| Ảnh hỏng, ảnh rỗng, phòng lạ, đồng hồ lệch 1 giờ | Báo lỗi hoặc cảnh báo, server không dừng |

Các giới hạn cần biết:

- Hệ thống không phân biệt được người thật với ảnh chụp giơ trước camera.
- Nếu ThingsBoard đang tắt mà server cũng bị tắt, các lượt chưa gửi không được tự gửi bù. Chúng vẫn nằm trong file CSV.
- Ảnh nằm trên Kafka quá 10 phút bị bỏ qua (`--max-age`), quá 1 giờ thì Kafka xóa.

## 7. Ảnh cần chụp cho báo cáo

| # | Chụp gì | Phải thấy |
|---|---|---|
| 1 | `docker ps` | `kafka` (healthy), `zookeeper` đang chạy |
| 2 | `test_receive.py` và `test_send.py` | Tin `{"Name": "Alice"}` |
| 3 | `recognize.py` chạy với `send_image.py`, file `PROCESSED.png` | Chữ PROCESSED trên ảnh |
| 4 | Lệnh liệt kê topic | `TEST`, `send_image`, `receive_result` |
| 5 | Thư mục ảnh của 3 thành viên | Số ảnh mỗi người |
| 6 | Terminal `classifier.py TRAIN` và `evaluate.py` | Độ chính xác trên 60%, ma trận nhầm lẫn |
| 7 | Terminal `evaluate_unknown.py` | Bảng ngưỡng khoảng cách |
| 8 | Hai Pi cùng USB camera | Ảnh chụp thật |
| 9 | Màn hình từng Pi | Tên, xác suất, `DA DIEM DANH` |
| 10 | Terminal server khi 2 Pi cùng gửi | Dòng `*** ĐIỂM DANH` của cả hai phòng |
| 11 | Người ngoài nhóm đứng trước camera | `Unknown`, không có dòng điểm danh |
| 12 | Dashboard ThingsBoard | Timestamp, Room ID, Student Name; hai phòng "đang gửi ảnh" |
| 13 | File Excel hoặc CSV tải từ dashboard | Đúng các dòng đã lọc |
| 14 | Bảng thống kê khi dừng `kafka_client.py` | `rtt_ms`, `server_ms`, `kafka_ms` |

## 8. Lỗi thường gặp

| Hiện tượng | Cách xử lý |
|---|---|
| Pi báo `Chưa kết nối được Kafka` | Kiểm tra `KAFKA_HOST` trong `server/.env`, chạy lại `docker compose ... up -d`, mở tường lửa cổng 9092, thử `nc -vz <IP laptop> 9092` trên Pi |
| Pi báo `quá 10 s chưa có kết quả` | Server chưa chạy, hoặc chưa hiện `Được giao partition` |
| Thành viên hay bị Unknown | Xem số `kc` trong log server. Nếu thường trên 0,85: chụp thêm ảnh bằng chính USB camera đó rồi train lại. Tạm thời có thể chạy server với `--max-distance 0.95`, nhưng dễ nhận nhầm người lạ hơn |
| Cảnh báo thiếu `facemodel_gallery.npz` | Chạy lại `classifier.py TRAIN` |
| `[ThingsBoard] ... bị từ chối` | Chờ ThingsBoard khởi động xong, hoặc chạy `thingsboard/provision.py` |
| Dashboard trống | Chọn lại khoảng thời gian ở biểu tượng đồng hồ (mặc định 1 ngày gần nhất) |
| Muốn điểm danh lại ngay khi demo | Giảm `cooldown_s` trong `config.json`, rồi khởi động lại server |
