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
        self.published = 0
        self.acked = 0
        self.released = False
        self.online = None  # None: chưa nối lần nào
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='lab6-{}-{}'.format(device, os.getpid()))
        self.client.username_pw_set(token)
        self.client.reconnect_delay_set(1, 15)
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_publish = self._on_publish
        # connect_async + loop_start: ThingsBoard chưa chạy thì tự thử lại, tin QoS 1 nằm chờ trong hàng đợi
        self.client.connect_async(host, port, keepalive=20)
        self.client.loop_start()

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            say('[ThingsBoard] {} bị từ chối: {} (ThingsBoard đang khởi động, hoặc chưa chạy provision.py)'.format(
                self.device, reason_code))
        else:
            self.online = True
            say('[ThingsBoard] {} đã kết nối'.format(self.device))

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        # Mỗi lần thử lại không được cũng gọi hàm này: chỉ báo một lần
        if reason_code.is_failure and self.online is not False:
            self.online = False
            say('[ThingsBoard] {} mất kết nối, đang thử lại (điểm danh vẫn được lưu và sẽ gửi bù)'.format(self.device))

    def _on_publish(self, client, userdata, mid, reason_code, properties):
        self.acked += 1
        if self.released and self.unsent() == 0:
            client.disconnect()

    def unsent(self):
        """Số tin QoS 1 chưa được ThingsBoard xác nhận (đang chờ trong hàng đợi của paho)."""
        return self.published - self.acked

    def next_ts(self, ts_ms):
        # ThingsBoard giữ một giá trị cho mỗi (device, key, ts): hai người cùng ảnh phải khác ts
        self.last_ts = max(ts_ms, self.last_ts + 1) if ts_ms > self.last_ts - 1000 else ts_ms
        return self.last_ts

    def publish(self, ts_ms, values):
        payload = json.dumps({'ts': ts_ms, 'values': values}, ensure_ascii=False)
        self.published += 1
        # Đang mất kết nối vẫn gọi được: tin QoS 1 nằm chờ rồi tự gửi khi nối lại
        self.client.publish(TELEMETRY_TOPIC, payload, qos=1)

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
        os.makedirs(csv_dir, exist_ok=True)
        self.reload()
        self.tb = config['thingsboard'] if use_thingsboard else None
        self.publishers = {}

    def _publisher(self, room_id):
        """Kết nối ThingsBoard khi phòng có ảnh đầu tiên. ThingsBoard ngắt phiên cũ khi có phiên mới dùng
        cùng token, nên mỗi phòng chỉ được một server (server đang giữ partition của phòng) kết nối."""
        if self.tb is None or room_id not in self.rooms:
            return None
        publisher = self.publishers.get(room_id)
        if publisher and publisher.released:
            if publisher.unsent():
                publisher.released = False
            else:
                publisher.close()
                del self.publishers[room_id]
        if room_id not in self.publishers:
            room = self.rooms[room_id]
            self.publishers[room_id] = RoomPublisher(
                room_id, room['device'], room['token'], self.tb['mqtt_host'], self.tb['mqtt_port'])
        return self.publishers[room_id]

    def release_rooms(self):
        """Kafka chia lại partition: ngắt kết nối mọi phòng (phòng còn tin chờ thì gửi xong mới ngắt).
        Phòng nào vẫn thuộc server này sẽ được nối lại khi có ảnh tiếp theo."""
        for room_id, publisher in list(self.publishers.items()):
            publisher.released = True
            if publisher.unsent() == 0:
                publisher.close()
                del self.publishers[room_id]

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
        publisher = self._publisher(room_id)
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
            publisher.publish(ts, {
                'timestamp': format_timestamp(ts), 'room_id': room_id, 'student_name': name,
                'student_id': student_id, 'confidence': round(prob, 4)})

    def heartbeat(self, room_id, client_id, ts_ms):
        publisher = self._publisher(room_id)
        if publisher:
            publisher.heartbeat(ts_ms, client_id)

    def close(self, wait_s=5):
        deadline = time.monotonic() + wait_s
        while any(p.unsent() for p in self.publishers.values()) and time.monotonic() < deadline:
            time.sleep(0.1)
        lost = sum(p.unsent() for p in self.publishers.values())
        if lost:
            say('CẢNH BÁO: {} tin chưa gửi được lên ThingsBoard, các lần điểm danh vẫn còn trong {}'.format(
                lost, self.csv_dir))
        for publisher in self.publishers.values():
            publisher.close()
