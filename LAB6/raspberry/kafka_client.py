#!/usr/bin/env python3
"""
LAB 6 - RASPBERRY PI CLIENT: GỬI ẢNH USB CAMERA QUA KAFKA, NHẬN KẾT QUẢ ĐIỂM DANH
Môn học: Công nghệ Internet of Things Hiện đại - UIT (NT532.R12 - Nhóm 10)

- Producer gửi ảnh JPEG lên topic send_image, kèm header request_id, client_id, room_id, captured_at.
- Consumer (luồng nền) đọc topic receive_result, chỉ giữ kết quả có client_id của mình, rồi hiện ra
  màn hình: khung mặt, tên, xác suất, trạng thái điểm danh.
- Đo thời gian mỗi ảnh (ms), ghi CSV: rtt_ms (từ lúc gửi đến lúc nhận kết quả), server_ms (xử lý trên
  server), kafka_ms = rtt_ms - server_ms (truyền qua mạng + Kafka + chờ đến lượt).

CÀI ĐẶT TRÊN PI (chép kafka_client.py và pi_client.py vào cùng thư mục):
  sudo apt install -y python3-opencv python3-numpy python3-requests python3-venv v4l-utils
  python3 -m venv --system-site-packages ~/lab6-venv
  ~/lab6-venv/bin/pip install kafka-python==3.0.13

CHẠY:
  ~/lab6-venv/bin/python kafka_client.py --broker <IP laptop>:9092 --client-id pi-01 --room B1.02
  ~/lab6-venv/bin/python kafka_client.py --broker <IP laptop>:9092 --client-id pi-02 --room B1.04
  Thêm --headless nếu chạy qua SSH; --camera 1 để đổi camera; bấm q hoặc Ctrl+C để dừng.
  Thử không cần camera: --images <file ảnh hoặc thư mục ảnh>
"""

import argparse
import csv
import glob
import json
import os
import queue
import sys
import threading
import time
import unicodedata
import uuid
from datetime import datetime

import cv2
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.errors import KafkaError

from pi_client import DEFAULT_CAMERA, SCRIPT_DIR, ImageFile, USBCamera, describe, fit_frame, log

TOPIC_IMAGES = "send_image"
TOPIC_RESULTS = "receive_result"
CSV_COLUMNS = ["idx", "timestamp", "client_id", "room_id", "encode_ms", "rtt_ms", "server_ms", "kafka_ms",
               "faces", "status"]
MAX_PENDING = 2       # đang chờ quá số ảnh này thì tạm ngừng gửi, để hình luôn mới
RESULT_SHOW_S = 3.0   # giữ kết quả trên màn hình bao lâu
ATTENDANCE_TEXT = {
    "recorded": "DA DIEM DANH",
    "already": "da diem danh luc",
    "confirming": "dang xac nhan...",
    "no_room": "phong chua khai bao",
}


def ascii_text(text):
    """Bỏ dấu tiếng Việt: cv2.putText chỉ vẽ được ASCII."""
    text = text.replace("đ", "d").replace("Đ", "D")
    return "".join(c for c in unicodedata.normalize("NFD", text) if not unicodedata.combining(c))


class ImageFolder:
    """Lần lượt gửi các ảnh trong thư mục (để thử khi không có camera)."""

    def __init__(self, path, width, height):
        files = sorted(f for f in glob.glob(os.path.join(path, "*"))
                       if f.lower().endswith((".jpg", ".jpeg", ".png", ".bmp")))
        if not files:
            raise SystemExit(f"Không có ảnh trong {path}")
        self._sources = [ImageFile(f) for f in files]
        self._size = (width, height)
        self._next = 0
        self.description = f"thư mục {path} ({len(files)} ảnh)"

    def read(self):
        frame = self._sources[self._next % len(self._sources)].read()
        self._next += 1
        return fit_frame(frame, *self._size)

    def close(self):
        pass


class ResultListener(threading.Thread):
    """Đọc receive_result ở luồng nền, đẩy kết quả của client này vào hàng đợi."""

    def __init__(self, broker, client_id):
        super().__init__(daemon=True)
        self.client_id = client_id
        self.results = queue.Queue()
        self.stopping = threading.Event()
        # Không dùng group_id: mọi client đều đọc toàn bộ topic rồi tự lọc theo client_id
        self.consumer = KafkaConsumer(bootstrap_servers=[broker], group_id=None, enable_auto_commit=False,
                                      auto_offset_reset="latest", fetch_max_wait_ms=100)
        partitions = self.consumer.partitions_for_topic(TOPIC_RESULTS)
        if not partitions:
            raise SystemExit(f"Chưa có topic {TOPIC_RESULTS}. Chạy docker compose up -d trong LAB6/server trước.")
        assigned = [TopicPartition(TOPIC_RESULTS, p) for p in partitions]
        self.consumer.assign(assigned)
        self.consumer.seek_to_end(*assigned)
        for tp in assigned:
            self.consumer.position(tp)  # chốt vị trí trước khi gửi ảnh đầu tiên, để không sót kết quả

    def run(self):
        me = self.client_id.encode("utf-8")
        while not self.stopping.is_set():
            try:
                batches = self.consumer.poll(timeout_ms=200)
            except KafkaError as error:
                log(f"Lỗi nhận kết quả: {error!r}")
                self.stopping.wait(1)
                continue
            received = time.perf_counter()
            for messages in batches.values():
                for message in messages:
                    if message.key != me:
                        continue
                    try:
                        self.results.put((received, json.loads(message.value.decode("utf-8"))))
                    except ValueError:
                        log("Bỏ qua kết quả không phải JSON")

    def close(self):
        self.stopping.set()
        self.join(timeout=3)
        self.consumer.close()


def connect(broker, client_id):
    while True:
        try:
            listener = ResultListener(broker, client_id)
            producer = KafkaProducer(bootstrap_servers=[broker], max_block_ms=3000,
                                     request_timeout_ms=5000, delivery_timeout_ms=8000)
            return producer, listener
        except KafkaError as error:
            log(f"Chưa kết nối được Kafka tại {broker}: {error!r}. Thử lại sau 3 s "
                "(kiểm tra IP laptop, KAFKA_HOST trong server/.env, Windows Firewall TCP 9092)")
            time.sleep(3)


def open_source(args):
    if args.images:
        if os.path.isdir(args.images):
            return ImageFolder(args.images, args.width, args.height)
        return ImageFile(args.images)
    return USBCamera(args.camera, args.width, args.height, args.rotate)


def describe_faces(result):
    parts = []
    for face in result["faces"]:
        text = f"{face['name']} {face['prob']:.2f}"
        if face.get("student_id"):
            text = f"{face['name']} ({face['student_id']}) {face['prob']:.2f}"
        state = face.get("attendance")
        if state == "recorded":
            text += f" [ĐÃ ĐIỂM DANH {face['attendance_time']}]"
        elif state == "already":
            text += f" [đã điểm danh lúc {face['attendance_time']}]"
        elif state == "confirming":
            text += " [đang xác nhận]"
        elif state == "no_room":
            text += " [phòng chưa khai báo trong config.json]"
        parts.append(text)
    return "; ".join(parts) or "không có mặt"


def draw(frame, result, rtt_ms, args):
    if result:
        for face in result["faces"]:
            x1, y1, x2, y2 = face["box"]
            state = face.get("attendance")
            color = (0, 0, 255) if face["label"] == "Unknown" else \
                (0, 200, 0) if state in ("recorded", "already") else (0, 165, 255)
            cv2.rectangle(frame, (x1, y1), (x2, y2), color, 2)
            cv2.putText(frame, f"{ascii_text(face['name'])} {face['prob']:.2f}", (x1, max(y1 - 8, 45)),
                        cv2.FONT_HERSHEY_SIMPLEX, 0.6, color, 2)
            if state:
                text = ATTENDANCE_TEXT.get(state, state)
                if state == "already":
                    text += " " + face["attendance_time"].split(" ")[0]
                cv2.putText(frame, text, (x1, min(y2 + 20, frame.shape[0] - 8)),
                            cv2.FONT_HERSHEY_SIMPLEX, 0.5, color, 2)
        info = f"{args.room} | {args.client_id} | RTT {rtt_ms:.0f} ms"
    else:
        info = f"{args.room} | {args.client_id} | dang cho ket qua"
    cv2.putText(frame, info, (10, 25), cv2.FONT_HERSHEY_SIMPLEX, 0.6, (0, 255, 255), 2)
    return frame


def print_summary(rows, csv_path):
    ok = [r for r in rows if r["status"] == "ok"]
    print(f"\n===== THỐNG KÊ: {len(rows)} ảnh, {len(ok)} có kết quả, {len(rows) - len(ok)} lỗi/quá hạn =====")
    if ok:
        columns = ["n", "mean", "median", "min", "max", "p95"]
        print(f"{'(ms)':<11}" + "".join(f"{c:>9}" for c in columns))
        for key in ("rtt_ms", "server_ms", "kafka_ms"):
            stats = describe([r[key] for r in ok])
            print(f"{key:<11}{stats['n']:>9}" + "".join(f"{stats[c]:>9.1f}" for c in columns[1:]))
    print(f"CSV: {csv_path}")


def parse_args():
    p = argparse.ArgumentParser(description="Client Raspberry Pi: gửi ảnh qua Kafka, nhận kết quả điểm danh")
    p.add_argument("--broker", default=os.environ.get("LAB6_KAFKA"),
                   help="IP:port của Kafka, vd 192.168.1.146:9092 (hoặc biến môi trường LAB6_KAFKA)")
    p.add_argument("--client-id", required=True, help="tên client, mỗi Pi một tên khác nhau, vd pi-01")
    p.add_argument("--room", required=True, help="Room ID, vd B1.02 (phải có trong config.json của server)")
    p.add_argument("--camera", default=DEFAULT_CAMERA, help="chỉ số USB camera hoặc /dev/videoX (mặc định 0)")
    p.add_argument("--images", help="gửi file ảnh hoặc các ảnh trong thư mục này thay cho camera")
    p.add_argument("--interval", type=float, default=1.0, help="gửi một ảnh mỗi số giây này (mặc định 1)")
    p.add_argument("--runs", type=int, default=0, help="số ảnh gửi, 0 = chạy đến khi dừng")
    p.add_argument("--width", type=int, default=640)
    p.add_argument("--height", type=int, default=480)
    p.add_argument("--quality", type=int, default=85, help="chất lượng JPEG (mặc định 85)")
    p.add_argument("--rotate", type=int, choices=[0, 90, 180, 270], default=0)
    p.add_argument("--timeout", type=float, default=10.0, help="chờ kết quả tối đa, giây (mặc định 10)")
    p.add_argument("--headless", action="store_true", help="không mở cửa sổ, chỉ in ra terminal")
    p.add_argument("--csv", help="file CSV (mặc định results/kafka_<client>_<thời gian>.csv cạnh script)")
    args = p.parse_args()
    if not args.broker:
        p.error("thiếu --broker (hoặc biến môi trường LAB6_KAFKA), vd --broker 192.168.1.146:9092")
    if args.interval <= 0 or args.runs < 0 or args.timeout <= 0:
        p.error("--interval, --timeout phải > 0 và --runs >= 0")
    if not args.headless and sys.platform.startswith("linux") and \
            not (os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY")):
        print("Không có màn hình (DISPLAY), tự chuyển sang --headless")
        args.headless = True
    return args


class Client:
    def __init__(self, args, producer, listener, source, writer, csv_file):
        self.args = args
        self.producer = producer
        self.listener = listener
        self.source = source
        self.writer = writer
        self.csv_file = csv_file
        self.pending = {}    # request_id -> (idx, lúc gửi, encode_ms)
        self.rows = []
        self.sent = 0
        self.latest = None   # (lúc nhận, kết quả, rtt_ms)

    def send(self, frame):
        captured_ms = int(time.time() * 1000)
        start = time.perf_counter()
        ok, jpeg = cv2.imencode(".jpg", frame, [cv2.IMWRITE_JPEG_QUALITY, self.args.quality])
        if not ok:
            log("Không nén được ảnh")
            return
        encode_ms = (time.perf_counter() - start) * 1000
        request_id = uuid.uuid4().hex
        self.sent += 1
        sent_at = time.perf_counter()
        try:
            # key = room_id: mọi ảnh của một phòng vào cùng partition, được xử lý đúng thứ tự
            self.producer.send(TOPIC_IMAGES, jpeg.tobytes(), key=self.args.room.encode("utf-8"), headers=[
                ("request_id", request_id.encode()),
                ("client_id", self.args.client_id.encode("utf-8")),
                ("room_id", self.args.room.encode("utf-8")),
                ("captured_at", str(captured_ms).encode()),
            ])
        except KafkaError as error:
            log(f"#{self.sent} không gửi được: {error!r}")
            self.record(self.sent, encode_ms, None, None, "", "send_error")
            return
        self.pending[request_id] = (self.sent, sent_at, encode_ms)

    def record(self, idx, encode_ms, rtt_ms, server_ms, faces, status):
        row = {"idx": idx, "timestamp": datetime.now().isoformat(timespec="milliseconds"),
               "client_id": self.args.client_id, "room_id": self.args.room, "encode_ms": round(encode_ms, 2),
               "rtt_ms": None if rtt_ms is None else round(rtt_ms, 2), "server_ms": server_ms,
               "kafka_ms": None if rtt_ms is None else round(rtt_ms - server_ms, 2),
               "faces": faces, "status": status}
        self.rows.append(row)
        self.writer.writerow(row)
        self.csv_file.flush()

    def collect(self):
        while True:
            try:
                received, result = self.listener.results.get_nowait()
            except queue.Empty:
                break
            entry = self.pending.pop(result.get("request_id"), None)
            if entry is None:
                continue  # đã tính quá hạn, hoặc của lần chạy trước
            idx, sent_at, encode_ms = entry
            rtt_ms = (received - sent_at) * 1000
            if result["status"] != "ok":
                log(f"#{idx} server báo lỗi: {result.get('error')}")
                self.record(idx, encode_ms, rtt_ms, result["server_ms"], "", "server_error")
                continue
            text = describe_faces(result)
            log(f"#{idx} {text} | RTT {rtt_ms:.0f} ms (server {result['server_ms']:.0f} ms)")
            self.record(idx, encode_ms, rtt_ms, result["server_ms"], text, "ok")
            self.latest = (received, result, rtt_ms)
        now = time.perf_counter()
        for request_id, (idx, sent_at, encode_ms) in list(self.pending.items()):
            if now - sent_at > self.args.timeout:
                del self.pending[request_id]
                log(f"#{idx} quá {self.args.timeout:.0f} s chưa có kết quả (server có đang chạy không?)")
                self.record(idx, encode_ms, None, None, "", "timeout")

    def run(self):
        args = self.args
        window = f"Lab6 - {ascii_text(args.room)} - {args.client_id}"
        next_send = time.perf_counter()
        frame = None
        while True:
            self.collect()
            done_sending = args.runs and self.sent >= args.runs
            if done_sending and not self.pending:
                return
            now = time.perf_counter()
            due = now >= next_send and not done_sending
            if frame is None or due or (not args.headless and not args.images):
                frame = self.source.read()
            if due and len(self.pending) < MAX_PENDING:
                self.send(frame)
                next_send = max(next_send + args.interval, now)
            if args.headless:
                time.sleep(0.01)
                continue
            result, rtt_ms = None, 0
            if self.latest and now - self.latest[0] < max(RESULT_SHOW_S, args.interval * 2):
                _, result, rtt_ms = self.latest
            cv2.imshow(window, draw(frame.copy(), result, rtt_ms, args))
            if cv2.waitKey(30) & 0xFF == ord("q"):
                return


def main():
    args = parse_args()
    csv_path = args.csv or os.path.join(
        SCRIPT_DIR, "results", f"kafka_{args.client_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv")
    os.makedirs(os.path.dirname(os.path.abspath(csv_path)), exist_ok=True)
    source = open_source(args)
    log(f"Nguồn ảnh: {source.description}")
    try:
        producer, listener = connect(args.broker, args.client_id)
    except KeyboardInterrupt:
        source.close()
        return
    listener.start()
    log(f"Kafka: {args.broker} | client {args.client_id} | phòng {args.room}")
    with open(csv_path, "w", newline="", encoding="utf-8-sig") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        client = Client(args, producer, listener, source, writer, csv_file)
        try:
            client.run()
        except KeyboardInterrupt:
            print()
            log("Dừng (Ctrl+C)")
        finally:
            source.close()
            listener.close()
            producer.close(timeout=3)
            if not args.headless:
                cv2.destroyAllWindows()
            print_summary(client.rows, csv_path)


if __name__ == "__main__":
    main()
