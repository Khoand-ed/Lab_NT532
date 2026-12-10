#!/usr/bin/env python3
"""
LAB 5 - RASPBERRY PI: CHỤP ẢNH KHUÔN MẶT LÀM DỮ LIỆU TRAIN (PI CAMERA CSI / IP CAMERA / USB)
Môn học: Công nghệ Internet of Things Hiện đại - UIT (NT532.R12 - Nhóm 10)

- Ảnh train và ảnh nhận diện lấy từ cùng camera, cùng độ phân giải (mặc định tối đa 640x480
  như pi_client.py, giữ nguyên tỉ lệ khung) để điều kiện ánh sáng, màu, góc máy giống nhau.
- Lưu <out>/<name>/<name>_NNN.jpg, đánh số tiếp nếu thư mục đã có ảnh.
- Tự động: chụp --count ảnh, mỗi ảnh cách nhau --interval giây. Thủ công (--manual): SPACE
  chụp, q thoát (--headless thì Enter chụp, q + Enter thoát).
- Trong lúc chụp nên đổi tư thế: nhìn thẳng, nghiêng trái/phải, ngước lên/cúi xuống, đổi
  biểu cảm, có/không đeo kính.
- Xong chép thư mục <name> sang laptop: LAB5/source/Dataset/raw/<name>, ví dụ:
    scp -r Dataset/raw/<name> <user>@<IP laptop>:<...>/LAB5/source/Dataset/raw/

CÀI ĐẶT: sudo apt install -y python3-picamera2 python3-opencv python3-numpy python3-requests
CHẠY:
  python3 capture.py --name khoa                   # Pi Camera CSI, 40 ảnh, mỗi 0.7 s
  python3 capture.py --name khoa --camera http://<IP ĐT>:8080/video   # IP Camera điện thoại
  python3 capture.py --name khoa --camera http://<IP ĐT>:8080/shot.jpg
  python3 capture.py --name khoa --camera 0        # USB Webcam (/dev/video0)
  python3 capture.py --name khoa --manual          # SPACE chụp, q thoát
  python3 capture.py --name khoa --headless --count 30
  Có thể đặt biến môi trường: export LAB5_CAMERA=http://<IP ĐT>:8080/video
  SSH không có màn hình sẽ tự chuyển --headless.
"""

import argparse
import os
import re
import sys
import threading
import time
import urllib.request
from urllib.parse import urlparse

import cv2
import numpy as np

DEFAULT_CAMERA = os.environ.get("LAB5_CAMERA")
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_OUT = os.path.join(SCRIPT_DIR, "Dataset", "raw")
CAMERA_WARMUP_S = 1.0  # chờ camera tự chỉnh sáng (AE/AWB) sau khi start
JPEG_QUALITY = 95
NAME_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")  # không dấu, không khoảng trắng
POSE_HINTS = ["Nhin thang", "Nghieng trai", "Nghieng phai", "Nguoc len", "Cui xuong",
              "Cuoi / doi bieu cam"]  # cv2.putText không hiện được tiếng Việt có dấu
ROTATE_CODES = {
    90: cv2.ROTATE_90_CLOCKWISE,
    180: cv2.ROTATE_180,
    270: cv2.ROTATE_90_COUNTERCLOCKWISE,
}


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


class PiCamera:
    """Camera CSI qua Picamera2. Định dạng 'RGB888' trả mảng theo thứ tự BGR, dùng thẳng với OpenCV."""

    def __init__(self, width, height, rotate=0):
        try:
            from picamera2 import Picamera2
        except ImportError as error:
            raise SystemExit(f"Không nạp được picamera2 ({error}). "
                             "Cài: sudo apt install -y python3-picamera2, hoặc dùng --camera.") from error
        self._rotate = rotate
        self._width = width
        self._height = height
        self._cam = Picamera2()
        config = self._cam.create_preview_configuration(
            main={"size": (width, height), "format": "RGB888"})
        self._cam.configure(config)
        self._cam.start()
        time.sleep(CAMERA_WARMUP_S)
        self.description = f"Pi Camera {width}x{height}"

    def read(self):
        frame = self._cam.capture_array("main")
        return fit_frame(frame, self._width, self._height, self._rotate)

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
        try:
            import requests
            self._session = requests.Session()
        except ImportError:
            self._session = None
        frame = self.read()
        self.description = f"IP Snapshot {url} ({frame.shape[1]}x{frame.shape[0]})"

    def _fetch_bytes(self):
        if self._session is not None:
            resp = self._session.get(self._url, timeout=self._timeout)
            resp.raise_for_status()
            return resp.content
        with urllib.request.urlopen(self._url, timeout=self._timeout) as resp:
            return resp.read()

    def read(self, retries=3):
        last_error = None
        for attempt in range(retries):
            try:
                raw = self._fetch_bytes()
                buf = np.frombuffer(raw, dtype=np.uint8)
                frame = cv2.imdecode(buf, cv2.IMREAD_COLOR) if buf.size else None
                if frame is not None:
                    return fit_frame(frame, self._width, self._height, self._rotate)
                last_error = RuntimeError("dữ liệu không phải ảnh hợp lệ")
            except Exception as error:
                last_error = error
            if attempt + 1 < retries:
                time.sleep(0.2)
        raise SystemExit(
            f"Không tải được ảnh từ {self._url} ({last_error}).\n"
            "Kiểm tra app IP Camera đã bật server chưa và điện thoại có cùng Wi-Fi với Pi không."
        )

    def close(self):
        if self._session is not None:
            self._session.close()


class StreamCamera:
    """IP Camera (HTTP MJPEG / RTSP) hoặc USB Webcam (0, 1, ...) qua OpenCV.

    Đọc khung hình liên tục ở luồng nền để luôn lấy khung hình mới nhất (không trễ bộ đệm).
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
        try:
            import requests
        except ImportError as error:
            raise SystemExit("Thiếu thư viện requests. Cài: sudo apt install -y python3-requests") from error
        self._requests = requests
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
        session = self._requests.Session()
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


def open_camera(camera_arg, width, height, rotate):
    if not camera_arg:
        return PiCamera(width, height, rotate)
    text = str(camera_arg).strip()
    if is_snapshot_url(text):
        return SnapshotCamera(text, width, height, rotate)
    if text.lower().startswith(("http://", "https://")):
        return HttpMjpegCamera(text, width, height, rotate)
    return StreamCamera(text, width, height, rotate)


def next_index(folder, name):
    """Số thứ tự tiếp theo sau các file <name>_NNN.jpg đã có."""
    pattern = re.compile(rf"^{re.escape(name)}_(\d+)\.jpg$", re.IGNORECASE)
    numbers = [int(m.group(1)) for m in map(pattern.match, os.listdir(folder)) if m]
    return max(numbers, default=0) + 1


def save(frame, folder, name, index):
    path = os.path.join(folder, f"{name}_{index:03d}.jpg")
    if not cv2.imwrite(path, frame, [cv2.IMWRITE_JPEG_QUALITY, JPEG_QUALITY]):
        raise SystemExit(f"Không ghi được {path}")
    return path


def draw_overlay(frame, taken, count, manual):
    """Vẽ bộ đếm và gợi ý tư thế lên bản sao của khung hình (ảnh lưu không có chữ)."""
    view = frame.copy()
    hint = POSE_HINTS[(taken // 5) % len(POSE_HINTS)]  # mỗi 5 ảnh đổi gợi ý
    cv2.putText(view, f"Da chup {taken}/{count}", (10, 30), cv2.FONT_HERSHEY_SIMPLEX, 0.8, (0, 255, 0), 2)
    cv2.putText(view, f"Tu the: {hint}", (10, 60), cv2.FONT_HERSHEY_SIMPLEX, 0.7, (0, 255, 255), 2)
    keys = "SPACE: chup | q: thoat" if manual else "q: thoat"
    cv2.putText(view, keys, (10, view.shape[0] - 15), cv2.FONT_HERSHEY_SIMPLEX, 0.6, (255, 255, 255), 2)
    return view


def parse_args():
    p = argparse.ArgumentParser(description="Chụp ảnh khuôn mặt bằng Pi Camera / IP Camera / USB làm dữ liệu train")
    p.add_argument("--name", required=True, help="tên thư mục của người (không dấu, không khoảng trắng)")
    p.add_argument("--camera", default=DEFAULT_CAMERA,
                   help="URL IP Camera (vd http://<IP>:8080/video hoặc /shot.jpg) hoặc chỉ số USB webcam (vd 0); "
                        "bỏ trống để dùng Pi Camera CSI (mặc định: biến LAB5_CAMERA)")
    p.add_argument("--rotate", type=int, choices=[0, 90, 180, 270], default=0,
                   help="xoay khung hình theo chiều kim đồng hồ (độ), dùng khi camera điện thoại bị xoay")
    p.add_argument("--count", type=int, default=40, help="số ảnh cần chụp (mặc định 40)")
    p.add_argument("--interval", type=float, default=0.7, help="giãn cách giữa 2 ảnh ở chế độ tự động, giây")
    p.add_argument("--manual", action="store_true", help="chụp thủ công: SPACE chụp, q thoát")
    p.add_argument("--out", default=DEFAULT_OUT, help="thư mục gốc lưu ảnh (mặc định Dataset/raw cạnh script)")
    p.add_argument("--width", type=int, default=640)
    p.add_argument("--height", type=int, default=480)
    p.add_argument("--headless", action="store_true", help="không mở cửa sổ")
    args = p.parse_args()
    if not NAME_PATTERN.match(args.name):
        p.error("--name chỉ gồm chữ không dấu, số, '_' hoặc '-', không có khoảng trắng (vd: nguyenvana)")
    if args.count <= 0 or args.interval < 0:
        p.error("--count phải > 0 và --interval phải >= 0")
    # không có màn hình (SSH không -X) thì cv2.imshow lỗi GTK -> tự chuyển headless
    if not args.headless and sys.platform.startswith("linux") and \
            not (os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY")):
        print("Không có màn hình (DISPLAY), tự chuyển sang --headless")
        args.headless = True
    return args


def main():
    args = parse_args()
    folder = os.path.join(args.out, args.name)
    os.makedirs(folder, exist_ok=True)
    index = next_index(folder, args.name)
    camera = open_camera(args.camera, args.width, args.height, args.rotate)
    window = "Lab5 - Capture"
    print(f"Nguồn ảnh: {camera.description}")
    print(f"Lưu vào {folder}, bắt đầu từ {args.name}_{index:03d}.jpg")

    taken = 0
    last_shot = 0.0
    try:
        while taken < args.count:
            if args.headless and args.manual:
                if input(f"[{taken}/{args.count}] Enter để chụp, q để thoát: ").strip().lower() == "q":
                    break
            frame = camera.read()
            if args.headless:
                shoot = args.manual or time.monotonic() - last_shot >= args.interval
            else:
                cv2.imshow(window, draw_overlay(frame, taken, args.count, args.manual))
                key = cv2.waitKey(1) & 0xFF
                if key == ord("q"):
                    break
                shoot = key == ord(" ") if args.manual else time.monotonic() - last_shot >= args.interval

            if shoot:
                path = save(frame, folder, args.name, index)
                last_shot = time.monotonic()
                index += 1
                taken += 1
                print(f"[{taken}/{args.count}] {path}")
            elif args.headless:
                time.sleep(0.02)
    except (KeyboardInterrupt, EOFError):
        print()
    finally:
        camera.close()
        if not args.headless:
            cv2.destroyAllWindows()
    print(f"Đã chụp {taken} ảnh vào {folder}")


if __name__ == "__main__":
    sys.exit(main())
