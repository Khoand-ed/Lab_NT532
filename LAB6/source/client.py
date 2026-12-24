import argparse
import base64
import json
import os
import sys
import time

import cv2
import requests

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
IMAGE_EXTS = ('.jpg', '.jpeg', '.png', '.bmp')

if hasattr(sys.stdout, 'reconfigure'):
    try:
        sys.stdout.reconfigure(encoding='utf-8', errors='replace')  # console Windows
    except ValueError:
        pass


def encode_image_to_base64(image_path):
    with open(image_path, 'rb') as image_file:
        return base64.b64encode(image_file.read()).decode('ascii')


def find_default_image():
    raw_dir = os.path.join(ROOT_DIR, 'Dataset', 'raw')
    if os.path.isdir(raw_dir):
        for root, dirs, files in os.walk(raw_dir):
            dirs.sort()
            for fname in sorted(files):
                if fname.lower().endswith(IMAGE_EXTS):
                    return os.path.join(root, fname)
    return None


def capture_usb_frame_base64(camera_arg, width, height, quality):
    source = int(camera_arg) if str(camera_arg).strip().isdigit() else str(camera_arg).strip()
    if sys.platform.startswith('linux'):
        cap = cv2.VideoCapture(source, cv2.CAP_V4L2)
        if not cap.isOpened():
            cap.release()
            cap = cv2.VideoCapture(source)
    else:
        cap = cv2.VideoCapture(source)

    if not cap.isOpened():
        raise SystemExit('Không mở được USB camera: {}'.format(source))

    try:
        cap.set(cv2.CAP_PROP_FRAME_WIDTH, width)
        cap.set(cv2.CAP_PROP_FRAME_HEIGHT, height)
        cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
        frame = None
        for _ in range(5):  # bỏ vài khung đầu để camera tự chỉnh sáng (AE/AWB)
            ok, raw = cap.read()
            if ok and raw is not None and raw.size > 0:
                frame = raw
            time.sleep(0.05)
        if frame is None:
            raise SystemExit('Không đọc được khung hình từ USB camera: {}'.format(source))
    finally:
        cap.release()

    ok, jpeg = cv2.imencode('.jpg', frame, [cv2.IMWRITE_JPEG_QUALITY, quality])
    if not ok:
        raise SystemExit('Không nén được khung hình JPEG từ USB camera')
    h, w = frame.shape[:2]
    return base64.b64encode(jpeg.tobytes()).decode('ascii'), w, h


def main():
    parser = argparse.ArgumentParser(description='Gửi ảnh (file hoặc USB camera) lên server /recog và đo thời gian')
    parser.add_argument('--url', default='http://127.0.0.1:8000/recog', help='URL API nhận diện')
    parser.add_argument('--image', help='Ảnh cần nhận diện (tương đối tính từ thư mục source/)')
    parser.add_argument('--camera', help='Chụp 1 khung từ USB camera (vd 0 hoặc /dev/video0) thay vì đọc file ảnh')
    parser.add_argument('--width', type=int, default=640, help='Chiều rộng khung hình USB camera (mặc định 640)')
    parser.add_argument('--height', type=int, default=480, help='Chiều cao khung hình USB camera (mặc định 480)')
    parser.add_argument('--quality', type=int, default=85, help='Chất lượng JPEG (mặc định 85)')
    args = parser.parse_args()

    if args.image and args.camera is not None:
        parser.error('Chỉ dùng một trong --image hoặc --camera')

    if args.camera is not None:
        encoded_image_data, width, height = capture_usb_frame_base64(
            args.camera, args.width, args.height, args.quality
        )
        print('Đã chụp 1 khung hình từ USB camera {} ({}x{})'.format(args.camera, width, height))
    else:
        if args.image:
            image_path = args.image if os.path.isabs(args.image) else os.path.join(ROOT_DIR, args.image)
        else:
            image_path = find_default_image()
            if not image_path:
                parser.error('Không tìm thấy ảnh mẫu trong Dataset/raw; hãy truyền --image hoặc --camera 0')
        if not os.path.isfile(image_path):
            raise SystemExit('Không tìm thấy file ảnh: {}'.format(image_path))
        encoded_image_data = encode_image_to_base64(image_path)
        width, height = 640, 480
        print('Gửi ảnh: {}'.format(image_path))

    data = {
        'image': encoded_image_data,
        'w': width,
        'h': height,
    }

    t0 = time.perf_counter()
    response = requests.post(args.url, data=data, timeout=30)
    rtt_ms = (time.perf_counter() - t0) * 1000

    print('Response from server (HTTP {}):'.format(response.status_code))
    try:
        print(json.dumps(response.json(), indent=2, ensure_ascii=False))
    except ValueError:
        print(response.text)
    print('Thời gian khứ hồi: {:.1f} ms'.format(rtt_ms))


if __name__ == '__main__':
    main()
