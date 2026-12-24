"""Edge server HTTP của Lab 5 (POST /recog). Lab 6 dùng kafka_server.py; giữ file này để so sánh."""
import argparse
import base64
import binascii
import sys
import time

from flask import Flask
from flask import request, jsonify
from flask_cors import CORS, cross_origin

from face_engine import DEFAULT_CLASSIFIER, DEFAULT_MODEL, FaceEngine, decode_image

# Console Windows có thể không dùng UTF-8
sys.stdout.reconfigure(encoding='utf-8', errors='replace')


def parse_arguments(argv):
    parser = argparse.ArgumentParser(description='Edge server nhận diện khuôn mặt (FaceNet + SVM)')
    parser.add_argument('--host', type=str, default='0.0.0.0', help='Địa chỉ lắng nghe')
    parser.add_argument('--port', type=int, default=8000, help='Cổng HTTP')
    parser.add_argument('--threshold', type=float, default=0.7,
                        help='Xác suất tối thiểu, thấp hơn thì trả về Unknown')
    parser.add_argument('--margin', type=int, default=32,
                        help='Lề quanh khung mặt khi cắt (giống lúc align)')
    parser.add_argument('--classifier', type=str, default=DEFAULT_CLASSIFIER, help='File SVM (.pkl)')
    parser.add_argument('--model', type=str, default=DEFAULT_MODEL, help='Model FaceNet (.pb)')
    return parser.parse_args(argv)


# Chỉ đọc tham số dòng lệnh khi chạy trực tiếp, import thì dùng mặc định
args = parse_arguments(sys.argv[1:] if __name__ == '__main__' else [])
engine = FaceEngine(args.classifier, args.model, args.threshold, args.margin)

app = Flask(__name__)
CORS(app)


@app.route('/')
@cross_origin()
def index():
    return "OK!"


@app.route('/health')
@cross_origin()
def health():
    return jsonify(status='ok', classes=list(engine.class_names), threshold=engine.threshold)


@app.route('/recog', methods=['POST'])
@cross_origin()
def upload_img_file():
    f = request.form.get('image')
    t_start = time.perf_counter()
    if not f:
        return jsonify(error='Thiếu trường image'), 400

    t0 = time.perf_counter()
    try:
        frame = decode_image(base64.b64decode(f))
    except (binascii.Error, ValueError):
        frame = None
    decode_ms = (time.perf_counter() - t0) * 1000
    if frame is None:
        return jsonify(error='Không giải mã được ảnh (base64 JPEG/PNG)'), 400

    try:
        result, timing = engine.recognize(frame)
    except Exception as e:
        print('Lỗi nhận diện: {}'.format(e))
        return jsonify(error='Lỗi nhận diện: {}'.format(e)), 500

    timing['decode_ms'] = decode_ms
    result['timing'] = timing
    print("Name: {}, Probability: {:.3f}, Faces: {}".format(result['name'], result['prob'], result['num_faces']))

    result['server_ms'] = (time.perf_counter() - t_start) * 1000
    response = jsonify(result)
    response.headers['X-Server-Ms'] = '{:.2f}'.format(result['server_ms'])
    return response


if __name__ == '__main__':
    engine.warm_up()
    print('Server lắng nghe {}:{}. Nếu Pi bị timeout: mở Windows Firewall cho TCP {} (Private + Public), '
          'vd. netsh advfirewall firewall add rule name="Lab6 Flask {}" dir=in action=allow protocol=TCP localport={} (chạy admin)'
          .format(args.host, args.port, args.port, args.port, args.port))
    app.run(debug=False, threaded=True, host=args.host, port=args.port)
