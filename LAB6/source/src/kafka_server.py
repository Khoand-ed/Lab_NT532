"""
LAB 6 - EDGE SERVER: NHẬN ẢNH TỪ KAFKA, NHẬN DIỆN BẰNG FACENET, TRẢ KẾT QUẢ QUA KAFKA, GHI ĐIỂM DANH
Môn học: Công nghệ Internet of Things Hiện đại - UIT (NT532.R12 - Nhóm 10)

  Pi --[send_image]--> server (MTCNN + FaceNet + SVM) --[receive_result]--> Pi
                          └--MQTT--> ThingsBoard (mỗi phòng một device)

- Ảnh: value = JPEG; header request_id, client_id, room_id, captured_at (ms); key = room_id nên
  mọi ảnh của một phòng vào cùng partition và được một server xử lý theo đúng thứ tự.
- Kết quả: JSON, key = client_id.
- Chạy thêm server ở terminal khác: Kafka tự chia partition (chung group_id).

CHẠY (trong thư mục source/):  python src/kafka_server.py
"""
import argparse
import json
import os
import signal
import sys
import time

os.environ.setdefault('TF_CPP_MIN_LOG_LEVEL', '2')  # ẩn cảnh báo thiếu CUDA, phải đặt trước khi import tensorflow

from kafka import ConsumerRebalanceListener, KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

from attendance import AttendanceBook, say
from face_engine import DEFAULT_CLASSIFIER, DEFAULT_MODEL, MAX_DISTANCE, ROOT_DIR, FaceEngine, decode_image

for stream in (sys.stdout, sys.stderr):
    stream.reconfigure(encoding='utf-8', errors='replace')

DEFAULT_CONFIG = os.path.join(os.path.dirname(ROOT_DIR), 'config.json')
MAX_MESSAGE_BYTES = 9000000
CLOCK_SKEW_MS = 30000  # giờ Pi lệch hơn mức này so với giờ broker nhận ảnh thì dùng giờ broker


def log(message):
    say('[{}] {}'.format(time.strftime('%H:%M:%S'), message))


def parse_arguments(argv):
    p = argparse.ArgumentParser(description='Edge server nhận diện khuôn mặt qua Kafka')
    p.add_argument('--config', default=DEFAULT_CONFIG, help='File config.json')
    p.add_argument('--broker', help='IP:port của Kafka (mặc định: kafka.bootstrap trong config.json)')
    p.add_argument('--threshold', type=float, default=0.7, help='Xác suất tối thiểu, thấp hơn là Unknown')
    p.add_argument('--max-distance', type=float, default=MAX_DISTANCE,
                   help='Khoảng cách tối đa tới ảnh đã học, lớn hơn là Unknown (mặc định %(default)s)')
    p.add_argument('--margin', type=int, default=32, help='Lề quanh khung mặt khi cắt (giống lúc align)')
    p.add_argument('--max-age', type=float, default=600,
                   help='Bỏ qua ảnh nằm trên Kafka lâu hơn số giây này (mặc định 600)')
    p.add_argument('--classifier', default=DEFAULT_CLASSIFIER, help='File SVM (.pkl)')
    p.add_argument('--model', default=DEFAULT_MODEL, help='Model FaceNet (.pb)')
    p.add_argument('--no-thingsboard', action='store_true', help='Chỉ lưu CSV, không gửi ThingsBoard')
    return p.parse_args(argv)


def connect(factory, what):
    """Kafka chưa sẵn sàng thì thử lại mỗi 3 giây."""
    while True:
        try:
            return factory()
        except KafkaError as error:
            log('Chưa kết nối được Kafka ({}): {}. Thử lại sau 3 s'.format(what, error))
            time.sleep(3)


def close_quietly(client):
    try:
        client.close()
    except KafkaError:
        pass


class ReloadOnAssign(ConsumerRebalanceListener):
    def __init__(self, book):
        self.book = book

    def on_partitions_revoked(self, revoked):
        self.book.release_rooms()

    def on_partitions_assigned(self, assigned):
        self.book.reload()
        log('Được giao partition: {}'.format(sorted(tp.partition for tp in assigned) or 'không có'))


def read_headers(message):
    headers = {}
    for key, value in message.headers or []:
        headers[key] = value.decode('utf-8', errors='replace') if value else ''
    return headers


def capture_time(headers, broker_ms):
    try:
        captured = int(headers.get('captured_at', ''))
    except ValueError:
        return broker_ms, None
    skew = captured - broker_ms
    return (broker_ms, skew) if abs(skew) > CLOCK_SKEW_MS else (captured, skew)


class Server:
    def __init__(self, args, config):
        self.args = args
        self.engine = FaceEngine(args.classifier, args.model, args.threshold, args.margin,
                                 args.max_distance)
        self.engine.warm_up()
        self.book = AttendanceBook(config, os.path.join(ROOT_DIR, 'results'), not args.no_thingsboard)
        missing = [label for label in self.engine.class_names if label not in config['students']]
        if missing:
            log('CẢNH BÁO: chưa có họ tên/MSSV trong config.json cho: {}'.format(', '.join(missing)))
        self.topic_out = config['kafka']['topic_results']
        self.skew_warned = set()
        self.running = True

    def process(self, message):
        """Xử lý một ảnh, trả về dict kết quả (None nếu bỏ qua)."""
        start = time.perf_counter()
        headers = read_headers(message)
        client_id = headers.get('client_id') or 'unknown'
        room_id = headers.get('room_id', '')
        queue_ms = max(0, time.time() * 1000 - message.timestamp)
        if queue_ms > self.args.max_age * 1000:
            return None
        ts_ms, skew = capture_time(headers, message.timestamp)
        if skew is not None and abs(skew) > CLOCK_SKEW_MS and client_id not in self.skew_warned:
            self.skew_warned.add(client_id)
            log('CẢNH BÁO: đồng hồ của {} lệch {:.0f} s, dùng giờ của broker'.format(client_id, skew / 1000))

        result = {'request_id': headers.get('request_id', ''), 'client_id': client_id, 'room_id': room_id,
                  'status': 'ok', 'faces': [], 'queue_ms': round(queue_ms, 1)}
        frame = decode_image(message.value or b'')
        if frame is None:
            result.update(status='error', error='Không giải mã được ảnh')
        else:
            try:
                recognized, timing = self.engine.recognize(frame)
                result['faces'] = self.attend(recognized['faces'], room_id, client_id, ts_ms)
                result['timing'] = {k: round(v, 1) for k, v in timing.items()}
            except Exception as error:  # một ảnh lỗi không được làm dừng server
                log('Lỗi nhận diện: {!r}'.format(error))
                result.update(status='error', error='Lỗi nhận diện: {}'.format(error))
        self.book.heartbeat(room_id, client_id, ts_ms)
        result['server_ms'] = round((time.perf_counter() - start) * 1000, 1)
        return result

    def attend(self, faces, room_id, client_id, ts_ms):
        # Hai khuôn mặt cùng một tên trong một ảnh: chỉ khuôn mặt có xác suất cao hơn được điểm danh
        best = {}
        for i, face in enumerate(faces):
            if face['name'] != 'Unknown' and (face['name'] not in best or face['prob'] > faces[best[face['name']]]['prob']):
                best[face['name']] = i
        output = []
        for i, face in enumerate(faces):
            label = face['name']
            name, student_id = ('Unknown', '') if label == 'Unknown' else self.book.student(label)
            item = {'label': label, 'name': name, 'student_id': student_id,
                    'prob': round(face['prob'], 4), 'box': face['box'], 'attendance': None,
                    'distance': None if face['distance'] is None else round(face['distance'], 3)}
            if best.get(label) == i:
                item['attendance'], item['attendance_time'] = self.book.observe(
                    room_id, client_id, ts_ms, label, face['prob'])
                if item['attendance'] == 'recorded':
                    log('*** ĐIỂM DANH: {} ({}) - phòng {} - {}'.format(
                        name, student_id, room_id, item['attendance_time']))
            output.append(item)
        return output

    def run(self, make_consumer, producer):
        consumer = make_consumer()
        skipped = 0
        while self.running:
            try:
                batches = consumer.poll(timeout_ms=500, max_records=10)
            except KafkaError as error:
                # Kafka khởi động lại / mất mạng: tạo lại consumer, đọc tiếp từ offset đã commit
                log('Mất kết nối Kafka: {!r}. Đang nối lại'.format(error))
                close_quietly(consumer)
                time.sleep(2)
                consumer = make_consumer()
                continue
            if not batches:
                continue
            for messages in batches.values():
                for message in messages:
                    result = self.process(message)
                    if result is None:
                        skipped += 1
                        continue
                    if skipped:
                        log('Đã bỏ qua {} ảnh cũ hơn {:.0f} s'.format(skipped, self.args.max_age))
                        skipped = 0
                    producer.send(self.topic_out, json.dumps(result, ensure_ascii=False).encode('utf-8'),
                                  key=result['client_id'].encode('utf-8'))
                    names = ', '.join('{} {:.2f}{}'.format(
                        f['name'], f['prob'], '' if f['distance'] is None else ' (kc {:.2f})'.format(f['distance']))
                        for f in result['faces'])
                    log('p{}#{} {}/{}: {} | chờ {:.0f} ms, xử lý {:.0f} ms'.format(
                        message.partition, message.offset, result['client_id'], result['room_id'] or '?',
                        result.get('error') or names or 'không có mặt', result['queue_ms'], result['server_ms']))
            # Gửi xong kết quả rồi mới commit: server chết giữa chừng thì ảnh được xử lý lại, không mất
            try:
                producer.flush(timeout=10)
                consumer.commit()
            except KafkaError as error:
                log('Chưa commit được offset: {!r}'.format(error))
        close_quietly(consumer)


def main():
    args = parse_arguments(sys.argv[1:])
    with open(args.config, encoding='utf-8') as f:
        config = json.load(f)
    kafka = config['kafka']
    broker = args.broker or os.environ.get('LAB6_KAFKA') or kafka['bootstrap']

    server = Server(args, config)
    producer = connect(lambda: KafkaProducer(bootstrap_servers=[broker]), 'producer')

    def make_consumer():
        consumer = connect(lambda: KafkaConsumer(
            bootstrap_servers=[broker], group_id=kafka['group_id'], auto_offset_reset='latest',
            enable_auto_commit=False, max_partition_fetch_bytes=MAX_MESSAGE_BYTES,
            session_timeout_ms=15000, heartbeat_interval_ms=3000), 'consumer')
        consumer.subscribe([kafka['topic_images']], listener=ReloadOnAssign(server.book))
        return consumer

    def stop(*_):
        server.running = False
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    log('Chờ ảnh ở topic {} trên {} (Ctrl+C để dừng)'.format(kafka['topic_images'], broker))
    try:
        server.run(make_consumer, producer)
    finally:
        log('Đang dừng...')
        close_quietly(producer)
        server.book.close()


if __name__ == '__main__':
    main()
