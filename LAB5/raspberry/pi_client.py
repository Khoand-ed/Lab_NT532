#!/usr/bin/env python3
"""
LAB 5 - RASPBERRY PI CLIENT: CHỤP ẢNH (PI CAMERA CSI / IP CAMERA / USB), GỬI LÊN EDGE SERVER
Môn học: Công nghệ Internet of Things Hiện đại - UIT (NT532.R12 - Nhóm 10)

KỊCH BẢN:
- Raspberry Pi 4 (Pi Camera v2.1, IP Camera điện thoại hoặc USB webcam) là client, laptop
  chạy src/face_rec_flask.py là edge server. Mỗi lần: chụp 1 khung hình -> nén JPEG -> base64
  -> POST /recog (form: image, w, h) -> nhận JSON {name, prob, num_faces, faces, server_ms, timing}.
- Đo thời gian mỗi yêu cầu (time.perf_counter, đơn vị ms):
    capture_ms  lấy khung hình từ camera
    encode_ms   nén JPEG + base64
    rtt_ms      từ ngay trước khi gửi ảnh đến khi nhận và đọc xong kết quả
                = TỔNG THỜI GIAN NHẬN DIỆN theo yêu cầu của đề
    server_ms   thời gian xử lý trên server (lấy từ JSON hoặc header X-Server-Ms)
    network_ms  = rtt_ms - server_ms (gửi body ảnh + nhận kết quả + HTTP; server_ms tính từ lúc nhận xong body)
  Mỗi yêu cầu ghi 1 dòng CSV; kết thúc in bảng thống kê (bỏ K yêu cầu warm-up đầu tiên).

CÀI ĐẶT TRÊN RASPBERRY PI OS BOOKWORM (dùng Python hệ thống, không cần venv/pip):
  sudo apt update
  sudo apt install -y python3-picamera2 python3-opencv python3-numpy python3-requests
  Kiểm tra camera CSI: rpicam-hello --list-cameras

CHẠY:
  python3 pi_client.py --server http://<IP laptop>:8000                              # Pi Camera CSI
  python3 pi_client.py --server http://<IP laptop>:8000 --camera http://<IP ĐT>:8080/video
  python3 pi_client.py --server http://<IP laptop>:8000 --camera http://<IP ĐT>:8080/shot.jpg
  python3 pi_client.py --server http://<IP laptop>:8000 --camera 0                   # USB Webcam
  python3 pi_client.py --server http://<IP laptop>:8000 --camera http://<IP ĐT>:8080/video --headless --runs 50 --interval 1
  LAB5_SERVER=http://<IP laptop>:8000 LAB5_CAMERA=http://<IP ĐT>:8080/video python3 pi_client.py
  python3 pi_client.py --server http://<IP laptop>:8000 --image anh.jpg --runs 5 --headless
  IP laptop: chạy ipconfig trên laptop, lấy IPv4 của card nối mạng LAN với Pi.
  SSH không có màn hình sẽ tự chuyển --headless.
"""

import argparse
import base64
import csv
import os
import statistics
import sys
import threading
import time
from datetime import datetime
from urllib.parse import urlparse

import cv2
import numpy as np
import requests

DEFAULT_SERVER = os.environ.get("LAB5_SERVER")  # không gán cứng IP: laptop nhận IP qua DHCP
DEFAULT_CAMERA = os.environ.get("LAB5_CAMERA")
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_COLUMNS = ["idx", "timestamp", "capture_ms", "encode_ms", "rtt_ms", "server_ms",
               "network_ms", "name", "prob", "num_faces", "status"]
CAMERA_WARMUP_S = 1.0  # chờ camera tự chỉnh sáng (AE/AWB) sau khi start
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


def is_snapshot_url(source):
    text = str(source).strip()
    if not text.lower().startswith(("http://", "https://")):
        return False
    path = urlparse(text).path.lower()
    return path.endswith((".jpg", ".jpeg", ".png", "/shot.jpg", "/photo.jpg", "/capture", "/snapshot"))


# ============================================================================
# NGUỒN ẢNH
# ============================================================================
class PiCamera:
    """Camera CSI qua Picamera2. Định dạng 'RGB888' trả mảng theo thứ tự BGR, dùng thẳng với OpenCV."""

    def __init__(self, width, height, rotate=0):
        try:
            from picamera2 import Picamera2  # import muộn để --image / --camera chạy được khi không có Picamera2
        except ImportError as error:
            raise SystemExit(f"Không nạp được picamera2 ({error}). "
                             "Cài: sudo apt install -y python3-picamera2, hoặc dùng --camera / --image.") from error
        self._width = width
        self._height = height
        self._rotate = rotate
        self._cam = Picamera2()
        config = self._cam.create_preview_configuration(
            main={"size": (width, height), "format": "RGB888"})
        self._cam.configure(config)
        self._cam.start()
        time.sleep(CAMERA_WARMUP_S)
        self.description = f"Pi Camera {width}x{height}"

    def read(self):
        # ascontiguousarray: phòng khi mảng có padding theo stride (OpenCV cần mảng liền)
        return fit_frame(self._cam.capture_array("main"), self._width, self._height, self._rotate)

    def close(self):
        self._cam.stop()
        self._cam.close()


class SnapshotCamera:
    """Đọc ảnh trực tiếp từ endpoint ảnh tĩnh của IP Camera điện thoại (vd .../shot.jpg)."""

    def __init__(self, url, width, height, rotate=0, timeout=5.0):
        self._url = url
        self._width = width
        self._height = height
        self._rotate = rotate
        self._timeout = timeout
        self._session = requests.Session()
        frame = self.read()
        self.description = f"IP Snapshot {url} ({frame.shape[1]}x{frame.shape[0]})"

    def read(self, retries=3):
        last_error = None
        for attempt in range(retries):
            try:
                resp = self._session.get(self._url, timeout=self._timeout)
                resp.raise_for_status()
                buf = np.frombuffer(resp.content, dtype=np.uint8)
                frame = cv2.imdecode(buf, cv2.IMREAD_COLOR) if buf.size else None
                if frame is not None:
                    return fit_frame(frame, self._width, self._height, self._rotate)
                last_error = RuntimeError("dữ liệu không phải ảnh hợp lệ")
            except requests.exceptions.RequestException as error:
                last_error = error
            if attempt + 1 < retries:
                time.sleep(0.2)
        raise SystemExit(
            f"Không tải được ảnh từ {self._url} ({last_error}).\n"
            "Kiểm tra app IP Camera đã bật server chưa và điện thoại có cùng Wi-Fi với Pi không."
        )

    def close(self):
        self._session.close()


class StreamCamera:
    """IP Camera (HTTP MJPEG / RTSP) hoặc USB Webcam (0, 1, ...) qua OpenCV.

    Đọc khung hình liên tục ở luồng nền để luôn lấy ảnh mới nhất (không bị trễ bộ đệm).
    """

    def __init__(self, source, width, height, rotate=0, open_timeout=10.0):
        self._source = int(source) if str(source).strip().isdigit() else str(source).strip()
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
                f"Quá thời gian chờ khung hình đầu tiên từ {source} ({open_timeout:.0f}s).\n"
                "Kiểm tra URL, điện thoại đã bấm Start Server chưa, và Pi có cùng Wi-Fi không.\n"
                "Gợi ý: IP Webcam dùng http://<IP>:8080/video hoặc /shot.jpg; DroidCam dùng http://<IP>:4747/video"
            )
        if self._error:
            err = self._error
            self.close()
            raise SystemExit(err)
        with self._lock:
            fh, fw = self._frame.shape[:2]
        kind = f"USB Camera {self._source}" if isinstance(self._source, int) else f"IP Camera {self._source}"
        self.description = f"{kind} ({fw}x{fh})"

    def _open_capture(self):
        cap = cv2.VideoCapture(self._source)
        if isinstance(self._source, int):
            cap.set(cv2.CAP_PROP_FRAME_WIDTH, self._width)
            cap.set(cv2.CAP_PROP_FRAME_HEIGHT, self._height)
        else:
            cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
        return cap

    def _loop(self):
        cap = self._open_capture()
        if not cap.isOpened():
            self._error = (
                f"Không mở được camera/luồng: {self._source}\n"
                "Gợi ý: IP Webcam dùng http://<IP>:8080/video hoặc /shot.jpg; DroidCam dùng http://<IP>:4747/video"
            )
            self._ready.set()
            return
        try:
            while not self._stop.is_set():
                ok, raw = cap.read()
                if ok and raw is not None:
                    frame = fit_frame(raw, self._width, self._height, self._rotate)
                    with self._lock:
                        self._frame = frame
                    self._ready.set()
                else:
                    if self._stop.wait(0.3):
                        break
                    cap.release()
                    cap = self._open_capture()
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


def _extract_boundary(content_type):
    for part in content_type.split(";"):
        part = part.strip()
        if part.lower().startswith("boundary="):
            b = part.split("=", 1)[1].strip().strip('"')
            if b:
                return (b if b.startswith("--") else "--" + b).encode("ascii", errors="ignore")
    return None


class HttpMjpegCamera:
    """Đọc luồng HTTP MJPEG trực tiếp bằng requests (tương thích tốt với DroidCam iOS / SimpleIPCamera / IP Webcam).

    Chạy luồng nền để luôn giữ khung hình mới nhất và tránh lỗi bộ giải mã FFmpeg của OpenCV trên Pi.
    """

    def __init__(self, url, width, height, rotate=0, open_timeout=10.0):
        self._url = url
        self._width = width
        self._height = height
        self._rotate = rotate
        self._lock = threading.Lock()
        self._ready = threading.Event()
        self._stop = threading.Event()
        self._frame = None
        self._error = None
        self._resp = None
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

        if not self._ready.wait(timeout=open_timeout):
            self.close()
            raise SystemExit(
                f"Quá thời gian chờ khung hình đầu tiên từ {url} ({open_timeout:.0f}s).\n"
                "Kiểm tra app trên điện thoại đang mở màn hình stream, không bị tab trình duyệt khác chiếm kết nối,\n"
                "và điện thoại + Pi đang cùng mạng Wi-Fi."
            )
        if self._error:
            err = self._error
            self.close()
            raise SystemExit(err)
        with self._lock:
            fh, fw = self._frame.shape[:2]
        self.description = f"IP MJPEG {url} ({fw}x{fh})"

    def _decode_and_store(self, jpg_bytes):
        buf = np.frombuffer(jpg_bytes, dtype=np.uint8)
        raw = cv2.imdecode(buf, cv2.IMREAD_COLOR) if buf.size else None
        if raw is not None:
            frame = fit_frame(raw, self._width, self._height, self._rotate)
            with self._lock:
                self._frame = frame
            self._ready.set()

    def _loop(self):
        session = requests.Session()
        try:
            while not self._stop.is_set():
                try:
                    resp = session.get(self._url, stream=True, timeout=(5.0, 10.0))
                    self._resp = resp
                    resp.raise_for_status()
                    ct = resp.headers.get("Content-Type", "").lower()
                    if ct.startswith("text/html"):
                        self._error = (
                            f"URL {self._url} trả về trang web HTML, không phải luồng video.\n"
                            "DroidCam iOS dùng: http://<IP_iPhone>:4747/video\n"
                            "IP Webcam Android dùng: http://<IP_ĐT>:8080/video hoặc /shot.jpg"
                        )
                        self._ready.set()
                        return
                    if ct.startswith("image/"):
                        self._decode_and_store(resp.content)
                        resp.close()
                        if self._stop.wait(0.05):
                            break
                        continue

                    boundary = _extract_boundary(resp.headers.get("Content-Type", ""))
                    buf = bytearray()
                    for chunk in resp.iter_content(chunk_size=4096):
                        if self._stop.is_set():
                            break
                        if not chunk:
                            continue
                        buf.extend(chunk)
                        if boundary:
                            while True:
                                start = buf.find(boundary)
                                if start == -1:
                                    break
                                end = buf.find(boundary, start + len(boundary))
                                if end == -1:
                                    break
                                part = bytes(buf[start + len(boundary):end])
                                del buf[:end]
                                sep = part.find(b"\r\n\r\n")
                                if sep != -1:
                                    body = part[sep + 4:]
                                else:
                                    sep2 = part.find(b"\n\n")
                                    body = part[sep2 + 2:] if sep2 != -1 else b""
                                if body:
                                    self._decode_and_store(body)
                        else:
                            while True:
                                a = buf.find(b"\xff\xd8")
                                if a == -1:
                                    if len(buf) > 2:
                                        del buf[:-2]
                                    break
                                b = buf.find(b"\xff\xd9", a + 2)
                                if b == -1:
                                    if a > 0:
                                        del buf[:a]
                                    break
                                self._decode_and_store(bytes(buf[a:b + 2]))
                                del buf[:b + 2]
                        if len(buf) > 5 * 1024 * 1024:
                            buf.clear()
                except Exception as error:
                    if not self._ready.is_set():
                        self._error = (
                            f"Không kết nối được luồng {self._url} ({error}).\n"
                            "Kiểm tra IP/cổng trên app (DroidCam iOS: http://<IP>:4747/video) và Wi-Fi."
                        )
                        self._ready.set()
                        return
                    if self._stop.wait(0.5):
                        break
                finally:
                    if self._resp is not None:
                        try:
                            self._resp.close()
                        except Exception:
                            pass
                        self._resp = None
        finally:
            session.close()

    def read(self):
        with self._lock:
            return self._frame.copy()

    def close(self):
        self._stop.set()
        if self._resp is not None:
            try:
                self._resp.close()
            except Exception:
                pass
        self._thread.join(timeout=2.0)


def open_source(args):
    if args.image:
        return ImageFile(args.image)
    if args.camera:
        text = str(args.camera).strip()
        if is_snapshot_url(text):
            return SnapshotCamera(text, args.width, args.height, args.rotate, args.timeout)
        if text.lower().startswith(("http://", "https://")):
            return HttpMjpegCamera(text, args.width, args.height, args.rotate)
        return StreamCamera(text, args.width, args.height, args.rotate)
    return PiCamera(args.width, args.height, args.rotate)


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
    """POST ảnh lên server, đo rtt_ms.

    Trả về (result, rtt_ms, status): result là dict JSON của server (None nếu lỗi),
    rtt_ms tính từ ngay trước khi gửi đến khi đọc xong JSON (None nếu không kết nối được).
    """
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
    p = argparse.ArgumentParser(description="Client Raspberry Pi: gửi ảnh camera lên server nhận diện, đo thời gian")
    p.add_argument("--server", default=DEFAULT_SERVER,
                   help="địa chỉ server, vd http://172.31.9.175:8000 (mặc định: biến môi trường LAB5_SERVER)")
    p.add_argument("--runs", type=int, default=0, help="số yêu cầu, 0 = chạy đến khi bấm q / Ctrl+C")
    p.add_argument("--interval", type=float, default=0.5, help="nghỉ giữa 2 yêu cầu, giây (mặc định 0.5)")
    p.add_argument("--warmup", type=int, default=1, help="số yêu cầu đầu không tính vào thống kê (mặc định 1)")
    p.add_argument("--width", type=int, default=640)
    p.add_argument("--height", type=int, default=480)
    p.add_argument("--quality", type=int, default=85, help="chất lượng JPEG (mặc định 85)")
    p.add_argument("--timeout", type=float, default=10.0, help="timeout HTTP, giây (mặc định 10)")
    p.add_argument("--csv", help="file CSV (mặc định results/timing_<thời gian>.csv cạnh script)")
    p.add_argument("--headless", action="store_true", help="không mở cửa sổ, chỉ in ra terminal")
    p.add_argument("--camera", default=DEFAULT_CAMERA,
                   help="URL IP Camera (vd http://<IP>:8080/video hoặc /shot.jpg) hoặc chỉ số USB webcam (vd 0); "
                        "bỏ trống để dùng Pi Camera CSI (mặc định: biến LAB5_CAMERA)")
    p.add_argument("--rotate", type=int, choices=[0, 90, 180, 270], default=0,
                   help="xoay khung hình theo chiều kim đồng hồ (độ), dùng khi camera điện thoại bị xoay")
    p.add_argument("--image", help="gửi file ảnh này thay cho camera")
    args = p.parse_args()
    if not args.server:
        p.error("thiếu --server (hoặc biến môi trường LAB5_SERVER), vd --server http://<IP laptop>:8000")
    if args.image and args.camera:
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
    window = "Lab5 - Face recognition"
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
