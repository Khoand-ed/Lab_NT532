"""Ghi điểm danh: chống ghi trùng, lưu CSV trên máy và gửi lên ThingsBoard qua MQTT."""
import csv
import json
import os
import sys
import time
from collections import defaultdict, deque
from datetime import datetime

import paho.mqtt.client as mqtt

TELEMETRY_TOPIC = 'v1/devices/me/telemetry'
CSV_COLUMNS = ['ts_ms', 'timestamp', 'room_id', 'label', 'student_name', 'student_id', 'confidence', 'client_id']
HEARTBEAT_S = 10


def say(message):
    # Ghi cả dòng một lần: callback MQTT chạy ở luồng riêng, print() thường có thể bị xen dòng
    sys.stdout.write(message + '\n')
    sys.stdout.flush()


def format_timestamp(ts_ms):
    """h:m:s d/m/y theo yêu cầu của đề, vd 14:05:09 24/12/2026 (giờ của laptop)."""
    return datetime.fromtimestamp(ts_ms / 1000).strftime('%H:%M:%S %d/%m/%Y')


class RoomPublisher:
    """Mỗi phòng là một device ThingsBoard, có một kết nối MQTT riêng (đăng nhập bằng token)."""

    def __init__(self, room_id, device, token, host, port):
        self.room_id = room_id
        self.device = device
        self.last_ts = 0
        self.last_heartbeat = 0.0
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='lab6-{}-{}'.format(device, os.getpid()))
        self.client.username_pw_set(token)
        self.client.reconnect_delay_set(1, 15)
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        # connect_async + loop_start: ThingsBoard chưa chạy thì tự thử lại, tin QoS 1 nằm chờ trong hàng đợi
        self.client.connect_async(host, port, keepalive=20)
        self.client.loop_start()

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            say('[ThingsBoard] {} bị từ chối: {} (đã chạy thingsboard/provision.py chưa?)'.format(
                self.device, reason_code))
        else:
            say('[ThingsBoard] {} đã kết nối'.format(self.device))

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            say('[ThingsBoard] {} mất kết nối ({}), đang thử lại'.format(self.device, reason_code))

    def next_ts(self, ts_ms):
        # ThingsBoard giữ một giá trị cho mỗi (device, key, ts): hai người cùng ảnh phải khác ts
        self.last_ts = max(ts_ms, self.last_ts + 1) if ts_ms > self.last_ts - 1000 else ts_ms
        return self.last_ts

    def publish(self, ts_ms, values):
        payload = json.dumps({'ts': ts_ms, 'values': values}, ensure_ascii=False)
        return self.client.publish(TELEMETRY_TOPIC, payload, qos=1)

    def heartbeat(self, ts_ms, client_id):
        """Báo phòng đang có client gửi ảnh, tối đa 10 giây một lần (chỉ khi đang có kết nối)."""
        now = time.monotonic()
        if now - self.last_heartbeat < HEARTBEAT_S or not self.client.is_connected():
            return
        self.last_heartbeat = now
        self.publish(ts_ms, {'client_id': client_id})

    def close(self):
        self.client.disconnect()
        self.client.loop_stop()


class AttendanceBook:
    """Mỗi người một dòng trong mỗi khoảng cooldown_s, tính riêng từng phòng.

    Người đó phải được nhận ra trong confirm_frames ảnh, trong vòng confirm_window_s giây, để một ảnh
    nhận nhầm không thành một lần điểm danh. Thời gian tính theo giờ chụp ảnh, nên ảnh tồn trên Kafka
    được xử lý muộn vẫn ghi đúng giờ.
    """

    def __init__(self, config, csv_dir, use_thingsboard=True):
        rules = config['attendance']
        self.cooldown_ms = int(rules['cooldown_s'] * 1000)
        self.confirm_frames = max(1, int(rules['confirm_frames']))
        self.confirm_window_ms = int(rules['confirm_window_s'] * 1000)
        self.students = config['students']
        self.rooms = config['rooms']
        self.csv_dir = csv_dir
        self.last_saved = {}
        self.sightings = defaultdict(deque)
        self.unsent = []
        os.makedirs(csv_dir, exist_ok=True)
        self.reload()
        tb = config['thingsboard']
        self.publishers = {}
        if use_thingsboard:
            for room_id, room in self.rooms.items():
                self.publishers[room_id] = RoomPublisher(
                    room_id, room['device'], room['token'], tb['mqtt_host'], tb['mqtt_port'])

    def student(self, label):
        info = self.students.get(label, {})
        return info.get('name', label), info.get('id', '')

    def _csv_path(self, ts_ms):
        return os.path.join(self.csv_dir, 'attendance_{}.csv'.format(
            datetime.fromtimestamp(ts_ms / 1000).strftime('%Y%m%d')))

    def reload(self):
        """Đọc lại các lần điểm danh gần đây, để khởi động lại server (hoặc Kafka giao phòng này từ
        server khác trên cùng máy) không ghi trùng."""
        now = int(time.time() * 1000)
        for path in {self._csv_path(now), self._csv_path(now - self.cooldown_ms - 3600 * 1000)}:
            if not os.path.exists(path):
                continue
            with open(path, newline='', encoding='utf-8-sig') as f:
                for row in csv.DictReader(f):
                    try:
                        key, ts = (row['room_id'], row['label']), int(row['ts_ms'])
                    except (KeyError, TypeError, ValueError):
                        continue
                    self.last_saved[key] = max(ts, self.last_saved.get(key, 0))

    def observe(self, room_id, client_id, ts_ms, label, prob):
        """Trả về (trạng thái, giờ điểm danh). Trạng thái: recorded / already / confirming / no_room."""
        if room_id not in self.rooms:
            return 'no_room', None
        key = (room_id, label)
        last = self.last_saved.get(key)
        if last is not None and ts_ms - last < self.cooldown_ms:
            return 'already', format_timestamp(last)

        seen = self.sightings[key]
        seen.append(ts_ms)
        while seen and ts_ms - seen[0] > self.confirm_window_ms:
            seen.popleft()
        if len(seen) < self.confirm_frames:
            return 'confirming', None
        seen.clear()
        self._save(room_id, client_id, ts_ms, label, prob)
        return 'recorded', format_timestamp(ts_ms)

    def _save(self, room_id, client_id, ts_ms, label, prob):
        name, student_id = self.student(label)
        publisher = self.publishers.get(room_id)
        ts = publisher.next_ts(ts_ms) if publisher else ts_ms
        self.last_saved[(room_id, label)] = ts
        path = self._csv_path(ts)
        is_new = not os.path.exists(path)
        try:
            # utf-8-sig: Excel mở đúng tiếng Việt
            with open(path, 'a', newline='', encoding='utf-8-sig' if is_new else 'utf-8') as f:
                writer = csv.writer(f)
                if is_new:
                    writer.writerow(CSV_COLUMNS)
                writer.writerow([ts, format_timestamp(ts), room_id, label, name, student_id,
                                 round(prob, 4), client_id])
        except OSError as error:  # vd file đang mở trong Excel
            say('CẢNH BÁO: không ghi được {}: {}'.format(path, error))
        if publisher:
            self.unsent.append(publisher.publish(ts, {
                'timestamp': format_timestamp(ts), 'room_id': room_id, 'student_name': name,
                'student_id': student_id, 'confidence': round(prob, 4)}))
            self.unsent = [info for info in self.unsent if not info.is_published()]

    def heartbeat(self, room_id, client_id, ts_ms):
        if room_id in self.publishers:
            self.publishers[room_id].heartbeat(ts_ms, client_id)

    def close(self, wait_s=5):
        deadline = time.monotonic() + wait_s
        while any(not info.is_published() for info in self.unsent) and time.monotonic() < deadline:
            time.sleep(0.1)
        lost = sum(not info.is_published() for info in self.unsent)
        if lost:
            say('CẢNH BÁO: {} lần điểm danh chưa gửi được lên ThingsBoard, vẫn còn trong {}'.format(
                lost, self.csv_dir))
        for publisher in self.publishers.values():
            publisher.close()
