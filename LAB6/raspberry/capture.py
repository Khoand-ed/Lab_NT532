#!/usr/bin/env python3
"""
LAB 6 - RASPBERRY PI: CHỤP ẢNH KHUÔN MẶT BẰNG USB CAMERA LÀM DỮ LIỆU TRAIN
Môn học: Công nghệ Internet of Things Hiện đại - UIT (NT532.R12 - Nhóm 10)

- Ảnh train và ảnh nhận diện lấy từ cùng USB camera, cùng độ phân giải (mặc định tối đa
  640x480 như pi_client.py, giữ nguyên tỉ lệ khung) để điều kiện ánh sáng, màu, góc máy giống nhau.
- Lưu <out>/<name>/<name>_NNN.jpg, đánh số tiếp nếu thư mục đã có ảnh.
- Tự động: chụp --count ảnh, mỗi ảnh cách nhau --interval giây. Thủ công (--manual): SPACE
  chụp, q thoát (--headless thì Enter chụp, q + Enter thoát).
- Trong lúc chụp nên đổi tư thế: nhìn thẳng, nghiêng trái/phải, ngước lên/cúi xuống, đổi
  biểu cảm, có/không đeo kính.
- Xong chép thư mục <name> sang laptop: LAB6/source/Dataset/raw/<name>, ví dụ:
    scp -r Dataset/raw/<name> <user>@<IP laptop>:<...>/LAB6/source/Dataset/raw/

CÀI ĐẶT TRÊN RASPBERRY PI OS BOOKWORM (dùng Python hệ thống, không cần venv/pip):
  sudo apt update
  sudo apt install -y python3-opencv python3-numpy v4l-utils
  Kiểm tra USB camera: lsusb && ls -l /dev/video* && v4l2-ctl --list-devices

CHẠY:
  python3 capture.py --name khoa                          # USB camera mặc định (0 / /dev/video0), 40 ảnh
  python3 capture.py --name khoa --camera 1               # Chọn USB camera khác (chỉ số 1)
  python3 capture.py --name khoa --camera /dev/video2     # Hoặc truyền trực tiếp đường dẫn thiết bị
  python3 capture.py --name khoa --manual                 # SPACE chụp, q thoát
  python3 capture.py --name khoa --headless --count 30
  Có thể đặt biến môi trường: export LAB6_CAMERA=0
  SSH không có màn hình sẽ tự chuyển --headless.
"""

import argparse
import glob
import os
import re
import sys
import threading
import time

import cv2
import numpy as np

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except ValueError:
        pass

DEFAULT_CAMERA = os.environ.get("LAB6_CAMERA") or os.environ.get("LAB5_CAMERA") or "0"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_OUT = os.path.join(SCRIPT_DIR, "Dataset", "raw")
CAMERA_WARMUP_S = 1.0  # chờ USB camera tự chỉnh sáng (AE/AWB) sau khi mở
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


class USBCamera:
    """USB Webcam qua OpenCV (ưu tiên backend V4L2 trên Linux / Raspberry Pi).

    Đọc khung hình liên tục ở luồng nền để luôn lấy ảnh mới nhất, tránh trễ do hàng đợi V4L2.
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
    p = argparse.ArgumentParser(description="Chụp ảnh khuôn mặt bằng USB camera trên Raspberry Pi làm dữ liệu train")
    p.add_argument("--name", required=True, help="tên thư mục của người (không dấu, không khoảng trắng)")
    p.add_argument("--camera", default=DEFAULT_CAMERA,
                   help="chỉ số USB camera (vd 0, 1) hoặc đường dẫn thiết bị (vd /dev/video0); "
                        "mặc định: biến môi trường LAB6_CAMERA hoặc 0")
    p.add_argument("--rotate", type=int, choices=[0, 90, 180, 270], default=0,
                   help="xoay khung hình theo chiều kim đồng hồ (độ), dùng khi gắn USB camera bị xoay")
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
    camera = USBCamera(args.camera, args.width, args.height, args.rotate)
    window = "Lab6 - Capture"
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
