#!/usr/bin/env python3
"""
LAB 6 - RASPBERRY PI CLIENT: CHỤP ẢNH TỪ USB CAMERA, GỬI LÊN EDGE SERVER
Môn học: Công nghệ Internet of Things Hiện đại - UIT (NT532.R12 - Nhóm 10)

KỊCH BẢN:
- Raspberry Pi + USB camera (mặc định chỉ số 0 / /dev/video0) là client, laptop
  chạy src/face_rec_flask.py là edge server. Mỗi lần: chụp 1 khung hình -> nén JPEG -> base64
  -> POST /recog (form: image, w, h) -> nhận JSON {name, prob, num_faces, faces, server_ms, timing}.
- Đo thời gian mỗi yêu cầu (time.perf_counter, đơn vị ms):
    capture_ms  lấy khung hình từ USB camera
    encode_ms   nén JPEG + base64
    rtt_ms      từ ngay trước khi gửi ảnh đến khi nhận và đọc xong kết quả
                = TỔNG THỜI GIAN NHẬN DIỆN
    server_ms   thời gian xử lý trên server (lấy từ JSON hoặc header X-Server-Ms)
    network_ms  = rtt_ms - server_ms (gửi body ảnh + nhận kết quả + HTTP; server_ms tính từ lúc nhận xong body)
  Mỗi yêu cầu ghi 1 dòng CSV; kết thúc in bảng thống kê (bỏ K yêu cầu warm-up đầu tiên).

CÀI ĐẶT TRÊN RASPBERRY PI OS BOOKWORM (dùng Python hệ thống, không cần venv/pip):
  sudo apt update
  sudo apt install -y python3-opencv python3-numpy python3-requests v4l-utils
  Kiểm tra USB camera: lsusb && ls -l /dev/video* && v4l2-ctl --list-devices

CHẠY:
  python3 pi_client.py --server http://<IP laptop>:8000                              # USB camera mặc định (0)
  python3 pi_client.py --server http://<IP laptop>:8000 --camera 1                   # USB camera chỉ số 1
  python3 pi_client.py --server http://<IP laptop>:8000 --camera /dev/video0         # Đường dẫn thiết bị V4L2
  python3 pi_client.py --server http://<IP laptop>:8000 --headless --runs 50 --interval 1
  LAB6_SERVER=http://<IP laptop>:8000 LAB6_CAMERA=0 python3 pi_client.py
  python3 pi_client.py --server http://<IP laptop>:8000 --image anh.jpg --runs 5 --headless
  IP laptop: chạy ipconfig trên laptop, lấy IPv4 của card nối mạng LAN với Pi.
  SSH không có màn hình sẽ tự chuyển --headless.
"""

import argparse
import base64
import csv
import glob
import os
import statistics
import sys
import threading
import time
from datetime import datetime

import cv2
import numpy as np
import requests

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except ValueError:
        pass

DEFAULT_SERVER = os.environ.get("LAB6_SERVER") or os.environ.get("LAB5_SERVER")
DEFAULT_CAMERA = os.environ.get("LAB6_CAMERA") or os.environ.get("LAB5_CAMERA") or "0"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_COLUMNS = ["idx", "timestamp", "capture_ms", "encode_ms", "rtt_ms", "server_ms",
               "network_ms", "name", "prob", "num_faces", "status"]
CAMERA_WARMUP_S = 1.0  # chờ USB camera tự chỉnh sáng (AE/AWB) sau khi mở
ROTATE_CODES = {
    90: cv2.ROTATE_90_CLOCKWISE,
    180: cv2.ROTATE_180,
    270: cv2.ROTATE_90_COUNTERCLOCKWISE,
}


def log(message):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {message}", flush=True)


def ms_since(start):
    return (time.perf_counter() - start) * 1000.0


def fit_frame(frame, width, height, rotate=0):
    """Xoay (nếu cần) và thu nhỏ khung hình giữ nguyên tỉ lệ, tránh méo mặt."""
    if rotate in ROTATE_CODES:
        frame = cv2.rotate(frame, ROTATE_CODES[rotate])
    h, w = frame.shape[:2]
    max_long, max_short = max(width, height), min(width, height)
    scale = min(max_long / w, max_short / h) if w >= h else min(max_short / w, max_long / h)
    if scale < 1.0:
        frame = cv2.resize(
            frame, (max(1, int(round(w * scale))), max(1, int(round(h * scale)))),
            interpolation=cv2.INTER_AREA,
        )
    return np.ascontiguousarray(frame)


def parse_usb_source(camera_arg):
    """Chuyển chuỗi --camera sang chỉ số int (0, 1, ...) hoặc đường dẫn thiết bị (/dev/video0)."""
    text = str(camera_arg).strip()
    if text.isdigit():
        return int(text)
    return text


def list_video_devices():
    """Liệt kê các node /dev/video* trên Linux để hỗ trợ gỡ lỗi."""
    if not sys.platform.startswith("linux"):
        return []
    return sorted(glob.glob("/dev/video*"))


def usb_camera_hint(source):
    devices = list_video_devices()
    dev_line = (
        f"Thiết bị video hiện có: {', '.join(devices)}\n"
        if devices else
        "Không tìm thấy /dev/video* nào (kiểm tra dây USB bằng lệnh: lsusb).\n"
    )
    return (
        f"Không mở hoặc không đọc được USB camera: {source}\n"
        + (dev_line if sys.platform.startswith("linux") else "")
        + "Kiểm tra:\n"
        + "  1. Cắm chắc USB camera vào Raspberry Pi (chạy: v4l2-ctl --list-devices)\n"
        + "  2. Thử chỉ số hoặc thiết bị khác: --camera 1 hoặc --camera /dev/video2\n"
        + "  3. Đảm bảo user thuộc nhóm 'video' (chạy: groups; thêm bằng: sudo usermod -aG video $USER)\n"
        + "  4. Đảm bảo không có chương trình nào khác đang mở camera."
    )


# ============================================================================
# NGUỒN ẢNH
# ============================================================================
class USBCamera:
    """USB Webcam qua OpenCV (ưu tiên backend V4L2 trên Linux / Raspberry Pi).

    Đọc khung hình liên tục ở luồng nền để luôn lấy ảnh mới nhất, tránh trễ bộ đệm V4L2.
    Tự thử định dạng MJPG để tránh nghẽn băng thông USB trên Pi và lùi về mặc định nếu webcam không hỗ trợ.
    """

    def __init__(self, source, width, height, rotate=0, open_timeout=10.0, warmup_s=CAMERA_WARMUP_S):
        self._source = parse_usb_source(source)
        self._width = width
        self._height = height
        self._rotate = rotate
        self._lock = threading.Lock()
        self._ready = threading.Event()
        self._stop = threading.Event()
        self._frame = None
        self._error = None
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

        if not self._ready.wait(timeout=open_timeout):
            self.close()
            raise SystemExit(
                f"Quá thời gian chờ khung hình đầu tiên từ USB camera {self._source} ({open_timeout:.0f}s).\n"
                + usb_camera_hint(self._source)
            )
        if self._error:
            err = self._error
            self.close()
            raise SystemExit(err)

        # Chờ camera ổn định phơi sáng/cân bằng trắng trong lúc luồng nền tiếp tục lấy khung mới
        if warmup_s > 0:
            time.sleep(warmup_s)

        with self._lock:
            fh, fw = self._frame.shape[:2]
        self.description = f"USB Camera {self._source} ({fw}x{fh})"

    def _open_capture(self, use_mjpg=True):
        if sys.platform.startswith("linux"):
            cap = cv2.VideoCapture(self._source, cv2.CAP_V4L2)
            if not cap.isOpened():
                cap.release()
                cap = cv2.VideoCapture(self._source)
        else:
            cap = cv2.VideoCapture(self._source)

        if not cap.isOpened():
            return cap

        if use_mjpg:
            cap.set(cv2.CAP_PROP_FOURCC, cv2.VideoWriter_fourcc(*"MJPG"))
        cap.set(cv2.CAP_PROP_FRAME_WIDTH, self._width)
        cap.set(cv2.CAP_PROP_FRAME_HEIGHT, self._height)
        cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
        return cap

    def _loop(self):
        use_mjpg = True
        cap = self._open_capture(use_mjpg=use_mjpg)
        if not cap.isOpened():
            use_mjpg = False
            cap = self._open_capture(use_mjpg=use_mjpg)
        if not cap.isOpened():
            self._error = usb_camera_hint(self._source)
            self._ready.set()
            return

        consecutive_failures = 0
        try:
            while not self._stop.is_set():
                ok, raw = cap.read()
                if ok and raw is not None and raw.size > 0:
                    consecutive_failures = 0
                    frame = fit_frame(raw, self._width, self._height, self._rotate)
                    with self._lock:
                        self._frame = frame
                    self._ready.set()
                else:
                    consecutive_failures += 1
                    if not self._ready.is_set() and use_mjpg and consecutive_failures >= 5:
                        # Webcam không hỗ trợ MJPG -> mở lại bằng định dạng pixel mặc định (vd YUYV)
                        use_mjpg = False
                        consecutive_failures = 0
                        cap.release()
                        cap = self._open_capture(use_mjpg=False)
                        continue
                    if self._stop.wait(0.2):
                        break
                    if consecutive_failures >= 10:
                        consecutive_failures = 0
                        cap.release()
                        cap = self._open_capture(use_mjpg=use_mjpg)
        finally:
            cap.release()

    def read(self):
        with self._lock:
            return self._frame.copy()

    def close(self):
        self._stop.set()
        self._thread.join(timeout=2.0)


class ImageFile:
    """Gửi lặp lại 1 file ảnh (thay cho camera, để thử trên laptop)."""

    def __init__(self, path):
        data = np.fromfile(path, dtype=np.uint8)  # đọc được cả đường dẫn có dấu trên Windows
        frame = cv2.imdecode(data, cv2.IMREAD_COLOR) if data.size else None
        if frame is None:
            raise SystemExit(f"Không đọc được ảnh: {path}")
        self._frame = frame
        self.description = f"file {path} ({frame.shape[1]}x{frame.shape[0]})"

    def read(self):
        return self._frame.copy()

    def close(self):
        pass


def open_source(args):
    if args.image:
        return ImageFile(args.image)
    camera_source = args.camera if args.camera is not None else DEFAULT_CAMERA
    return USBCamera(camera_source, args.width, args.height, args.rotate)


# ============================================================================
# GỬI ẢNH VÀ ĐO THỜI GIAN
# ============================================================================
def encode_frame(frame, quality):
    """BGR -> JPEG -> chuỗi base64."""
    ok, jpeg = cv2.imencode(".jpg", frame, [cv2.IMWRITE_JPEG_QUALITY, quality])
    if not ok:
        raise RuntimeError("cv2.imencode lỗi")
    return base64.b64encode(jpeg.tobytes()).decode("ascii")


def recognize(session, url, image_b64, width, height, timeout):
    data = {"image": image_b64, "w": width, "h": height}
    start = time.perf_counter()
    try:
        response = session.post(url, data=data, timeout=timeout)
    except requests.exceptions.ConnectionError:  # gồm cả ConnectTimeout
        return None, None, "conn_error"
    except requests.exceptions.Timeout:  # server xử lý quá --timeout
        return None, None, "timeout"
    except requests.exceptions.RequestException as error:
        log(f"Lỗi HTTP: {error}")
        return None, None, "request_error"
    try:
        result = response.json()
    except ValueError:  # server không trả JSON
        result = None
    rtt_ms = ms_since(start)
    if response.status_code != 200 or not isinstance(result, dict):
        detail = result.get("error", result) if isinstance(result, dict) else response.text[:200]
        log(f"Server trả về {response.status_code}: {detail}")
        return None, rtt_ms, f"http_{response.status_code}"
    if "server_ms" not in result and "X-Server-Ms" in response.headers:
        result["server_ms"] = float(response.headers["X-Server-Ms"])
    return result, rtt_ms, "ok"


def check_server(session, base_url, timeout):
    """GET /health để in danh sách lớp và ngưỡng (lỗi thì chỉ cảnh báo)."""
    try:
        info = session.get(base_url + "/health", timeout=timeout).json()
        log(f"Server OK: lớp {info.get('classes')}, ngưỡng {info.get('threshold')}")
    except (requests.exceptions.RequestException, ValueError) as error:
        log(f"CẢNH BÁO: không gọi được {base_url}/health ({error.__class__.__name__}), vẫn tiếp tục")


def fmt(value, digits=1):
    return "" if value is None else f"{value:.{digits}f}"


# ============================================================================
# THỐNG KÊ
# ============================================================================
def describe(values):
    """n, mean, median, min, max, p95, std (độ lệch chuẩn mẫu)."""
    arr = np.asarray(values, dtype=float)
    return {
        "n": len(arr),
        "mean": arr.mean(),
        "median": float(np.median(arr)),
        "min": arr.min(),
        "max": arr.max(),
        "p95": float(np.percentile(arr, 95)),
        "std": statistics.stdev(arr) if len(arr) > 1 else 0.0,
    }


def print_summary(rows, warmup, csv_path):
    measured = [r for r in rows if r["idx"] > warmup]
    ok_rows = [r for r in measured if r["status"] == "ok"]
    print()
    print(f"===== THỐNG KÊ: {len(rows)} yêu cầu, bỏ {min(warmup, len(rows))} warm-up, "
          f"{len(ok_rows)} thành công, {len(measured) - len(ok_rows)} lỗi =====")
    if ok_rows:
        header = ["n", "mean", "median", "min", "max", "p95", "std"]
        print(f"{'(ms)':<12}" + "".join(f"{h:>9}" for h in header))
        for key in ("rtt_ms", "server_ms", "network_ms"):
            values = [r[key] for r in ok_rows if r[key] is not None]
            if not values:
                continue
            s = describe(values)
            print(f"{key:<12}{s['n']:>9}" + "".join(f"{s[h]:>9.1f}" for h in header[1:]))
        counts = {}
        for r in ok_rows:
            counts[r["name"]] = counts.get(r["name"], 0) + 1
        print("Kết quả nhận diện: " + ", ".join(
            f"{name}: {n}" for name, n in sorted(counts.items(), key=lambda kv: -kv[1])))
    errors = {}
    for r in measured:
        if r["status"] != "ok":
            errors[r["status"]] = errors.get(r["status"], 0) + 1
    if errors:
        print("Lỗi: " + ", ".join(f"{k}: {v}" for k, v in errors.items()))
    print(f"CSV: {csv_path}")


# ============================================================================
# HIỂN THỊ
# ============================================================================
def draw_result(frame, result, rtt_ms, status):
    """Vẽ khung mặt, tên + xác suất và RTT lên ảnh (cv2.putText không hỗ trợ tiếng Việt có dấu)."""
    if result:
        for face in result.get("faces", []):
            x1, y1, x2, y2 = [int(v) for v in face["box"]]
            color = (0, 0, 255) if face["name"] == "Unknown" else (0, 200, 0)
            cv2.rectangle(frame, (x1, y1), (x2, y2), color, 2)
            label = f"{face['name']} {face['prob']:.2f}"
            cv2.putText(frame, label, (x1, max(y1 - 8, 15)), cv2.FONT_HERSHEY_SIMPLEX, 0.6, color, 2)
        text = f"RTT {rtt_ms:.0f} ms | server {result.get('server_ms', 0):.0f} ms"
    else:
        text = f"Loi: {status}"
    cv2.putText(frame, text, (10, 25), cv2.FONT_HERSHEY_SIMPLEX, 0.7, (0, 255, 255), 2)
    return frame


# ============================================================================
# CHƯƠNG TRÌNH CHÍNH
# ============================================================================
def parse_args():
    p = argparse.ArgumentParser(description="Client Raspberry Pi: gửi ảnh USB camera lên server nhận diện, đo thời gian")
    p.add_argument("--server", default=DEFAULT_SERVER,
                   help="địa chỉ server, vd http://172.31.9.175:8000 (mặc định: biến môi trường LAB6_SERVER)")
    p.add_argument("--runs", type=int, default=0, help="số yêu cầu, 0 = chạy đến khi bấm q / Ctrl+C")
    p.add_argument("--interval", type=float, default=0.5, help="nghỉ giữa 2 yêu cầu, giây (mặc định 0.5)")
    p.add_argument("--warmup", type=int, default=1, help="số yêu cầu đầu không tính vào thống kê (mặc định 1)")
    p.add_argument("--width", type=int, default=640)
    p.add_argument("--height", type=int, default=480)
    p.add_argument("--quality", type=int, default=85, help="chất lượng JPEG (mặc định 85)")
    p.add_argument("--timeout", type=float, default=10.0, help="timeout HTTP, giây (mặc định 10)")
    p.add_argument("--csv", help="file CSV (mặc định results/timing_<thời gian>.csv cạnh script)")
    p.add_argument("--headless", action="store_true", help="không mở cửa sổ, chỉ in ra terminal")
    p.add_argument("--camera", default=None,
                   help="chỉ số USB camera (vd 0, 1) hoặc đường dẫn thiết bị (vd /dev/video0); "
                        "bỏ trống để dùng mặc định (biến LAB6_CAMERA hoặc 0)")
    p.add_argument("--rotate", type=int, choices=[0, 90, 180, 270], default=0,
                   help="xoay khung hình theo chiều kim đồng hồ (độ), dùng khi gắn USB camera bị xoay")
    p.add_argument("--image", help="gửi file ảnh này thay cho USB camera")
    args = p.parse_args()
    if not args.server:
        p.error("thiếu --server (hoặc biến môi trường LAB6_SERVER), vd --server http://<IP laptop>:8000")
    if args.image and args.camera is not None:
        p.error("chỉ dùng một trong --image hoặc --camera")
    if args.runs < 0 or args.warmup < 0 or args.interval < 0:
        p.error("--runs, --warmup, --interval phải >= 0")
    if not 1 <= args.quality <= 100:
        p.error("--quality phải trong khoảng 1..100")
    # không có màn hình (SSH không -X) thì cv2.imshow lỗi GTK -> tự chuyển headless
    if not args.headless and sys.platform.startswith("linux") and \
            not (os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY")):
        print("Không có màn hình (DISPLAY), tự chuyển sang --headless")
        args.headless = True
    return args


def main():
    args = parse_args()
    base_url = args.server.rstrip("/")
    if base_url.endswith("/recog"):
        base_url = base_url[:-len("/recog")]
    url = base_url + "/recog"

    csv_path = args.csv or os.path.join(
        SCRIPT_DIR, "results", f"timing_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv")
    os.makedirs(os.path.dirname(os.path.abspath(csv_path)), exist_ok=True)

    source = open_source(args)
    session = requests.Session()
    log(f"Nguồn ảnh: {source.description}")
    log(f"Server: {url}")
    check_server(session, base_url, args.timeout)

    rows = []
    window = "Lab6 - Face recognition"
    try:
        with open(csv_path, "w", newline="", encoding="utf-8") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=CSV_COLUMNS)
            writer.writeheader()
            idx = 0
            while args.runs == 0 or idx < args.runs:
                idx += 1
                start = time.perf_counter()
                frame = source.read()
                capture_ms = ms_since(start)

                start = time.perf_counter()
                image_b64 = encode_frame(frame, args.quality)
                encode_ms = ms_since(start)

                result, rtt_ms, status = recognize(session, url, image_b64, frame.shape[1],
                                                   frame.shape[0], args.timeout)
                server_ms = result.get("server_ms") if result else None
                network_ms = rtt_ms - server_ms if server_ms is not None else None
                row = {
                    "idx": idx,
                    "timestamp": datetime.now().isoformat(timespec="milliseconds"),
                    "capture_ms": round(capture_ms, 2),
                    "encode_ms": round(encode_ms, 2),
                    "rtt_ms": round(rtt_ms, 2) if rtt_ms is not None else None,
                    "server_ms": round(server_ms, 2) if server_ms is not None else None,
                    "network_ms": round(network_ms, 2) if network_ms is not None else None,
                    "name": result.get("name", "") if result else "",
                    "prob": round(result.get("prob", 0.0), 4) if result else None,
                    "num_faces": result.get("num_faces", 0) if result else None,
                    "status": status,
                }
                rows.append(row)
                writer.writerow(row)
                csv_file.flush()

                tag = " (warm-up)" if idx <= args.warmup else ""
                if status == "ok":
                    log(f"#{idx}{tag} {row['name']} p={row['prob']:.2f} mặt={row['num_faces']} | "
                        f"chụp {fmt(capture_ms)} nén {fmt(encode_ms)} RTT {fmt(rtt_ms)} "
                        f"server {fmt(server_ms)} mạng {fmt(network_ms)} ms")
                else:
                    log(f"#{idx}{tag} LỖI {status}" + (f" sau {fmt(rtt_ms)} ms" if rtt_ms else ""))

                # lỗi thì chờ ít nhất 1 giây rồi thử lại, không gửi dồn
                delay = args.interval if status == "ok" else max(args.interval, 1.0)
                if args.headless:
                    if args.runs == 0 or idx < args.runs:
                        time.sleep(delay)
                else:
                    cv2.imshow(window, draw_result(frame, result, rtt_ms, status))
                    if cv2.waitKey(max(1, int(delay * 1000))) & 0xFF == ord("q"):
                        break
    except KeyboardInterrupt:
        print()
        log("Dừng (Ctrl+C)")
    finally:
        source.close()
        session.close()
        if not args.headless:
            cv2.destroyAllWindows()
        print_summary(rows, args.warmup, csv_path)


if __name__ == "__main__":
    sys.exit(main())
