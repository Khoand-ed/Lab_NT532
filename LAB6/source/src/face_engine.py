"""Nhận diện khuôn mặt: MTCNN tìm mặt -> FaceNet trích đặc trưng -> SVM phân loại.

Dùng chung cho face_rec_flask.py (HTTP, Lab 5) và kafka_server.py (Kafka, Lab 6).
"""
import os
import pickle
import time

import cv2
import numpy as np
import tensorflow as tf
from PIL import Image

import align.detect_face
import facenet

MINSIZE = 20
THRESHOLD = [0.6, 0.7, 0.7]
FACTOR = 0.709
INPUT_IMAGE_SIZE = 160

# Thư mục src/ và thư mục gốc source/ (chạy được từ cwd bất kỳ)
SRC_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT_DIR = os.path.dirname(SRC_DIR)
DEFAULT_CLASSIFIER = 'Models/facemodel.pkl'
DEFAULT_MODEL = 'Models/20180402-114759.pb'
MAX_DISTANCE = 0.85  # chọn bằng evaluate_unknown.py


def resolve_path(path):
    # Đường dẫn tương đối tính từ thư mục gốc source/
    return path if os.path.isabs(path) else os.path.join(ROOT_DIR, path)


def decode_image(data):
    # bytes JPEG/PNG -> ảnh RGB (H, W, 3); None nếu không giải mã được
    buf = np.frombuffer(data, dtype=np.uint8)
    if buf.size == 0:
        return None
    try:
        frame = cv2.imdecode(buf, cv2.IMREAD_COLOR)  # luôn 3 kênh, kể cả JPEG xám
    except cv2.error:
        return None
    if frame is None:
        return None
    return cv2.cvtColor(frame, cv2.COLOR_BGR2RGB)  # model được train bằng ảnh RGB


class FaceEngine:
    def __init__(self, classifier=DEFAULT_CLASSIFIER, model=DEFAULT_MODEL, threshold=0.7, margin=32,
                 max_distance=MAX_DISTANCE):
        self.threshold = threshold
        self.margin = margin
        self.max_distance = max_distance
        with open(resolve_path(classifier), 'rb') as file:
            self.model, self.class_names = pickle.load(file)
        print('Đã nạp SVM, các lớp: {}'.format(', '.join(self.class_names)))
        self.gallery = self._load_gallery(os.path.splitext(resolve_path(classifier))[0] + '_gallery.npz')

        with tf.Graph().as_default():
            gpu_options = tf.compat.v1.GPUOptions(per_process_gpu_memory_fraction=0.6)
            self.sess = tf.compat.v1.Session(
                config=tf.compat.v1.ConfigProto(gpu_options=gpu_options, log_device_placement=False))
            with self.sess.as_default():
                # Tạo MTCNN trước: nạp trọng số của nó sau khi graph đã có FaceNet chậm hơn nhiều
                self.pnet, self.rnet, self.onet = align.detect_face.create_mtcnn(
                    self.sess, os.path.join(SRC_DIR, 'align'))
                facenet.load_model(resolve_path(model))
                graph = tf.compat.v1.get_default_graph()
                self.images_placeholder = graph.get_tensor_by_name('input:0')
                self.embeddings = graph.get_tensor_by_name('embeddings:0')
                self.phase_train_placeholder = graph.get_tensor_by_name('phase_train:0')

    def _load_gallery(self, path):
        """Đặc trưng các ảnh train, theo từng lớp. SVM chỉ biết các lớp đã học nên luôn chọn một thành viên
        cho người lạ, có khi với xác suất cao; khoảng cách tới ảnh đã học mới cho biết đó là người lạ."""
        if not os.path.exists(path):
            print('CẢNH BÁO: thiếu {}, người lạ dễ bị nhận nhầm. Train lại bằng classifier.py TRAIN'.format(path))
            return None
        data = np.load(path)
        if list(data['class_names']) != list(self.class_names):
            print('CẢNH BÁO: {} không khớp với SVM, bỏ qua. Train lại bằng classifier.py TRAIN'.format(path))
            return None
        return [data['embeddings'][data['labels'] == c] for c in range(len(self.class_names))]

    def recognize(self, frame, threshold=None, margin=None):
        threshold = self.threshold if threshold is None else threshold
        margin = self.margin if margin is None else margin
        timing = {}

        t0 = time.perf_counter()
        bounding_boxes, _ = align.detect_face.detect_face(
            frame, MINSIZE, self.pnet, self.rnet, self.onet, THRESHOLD, FACTOR)
        timing['detect_ms'] = (time.perf_counter() - t0) * 1000

        faces_found = bounding_boxes.shape[0]
        timing['embed_ms'] = 0.0
        timing['classify_ms'] = 0.0
        result = {'name': 'Unknown', 'prob': 0.0, 'num_faces': faces_found, 'faces': []}
        if faces_found == 0:
            return result, timing

        img_h, img_w = frame.shape[0:2]
        det = bounding_boxes[:, 0:4]
        boxes = []
        cropped_faces = []
        t0 = time.perf_counter()
        for i in range(faces_found):
            bb = np.zeros(4, dtype=np.int32)
            bb[0] = np.maximum(det[i][0] - margin / 2, 0)
            bb[1] = np.maximum(det[i][1] - margin / 2, 0)
            bb[2] = np.minimum(det[i][2] + margin / 2, img_w)
            bb[3] = np.minimum(det[i][3] + margin / 2, img_h)
            if bb[2] <= bb[0] or bb[3] <= bb[1]:
                continue
            cropped = frame[bb[1]:bb[3], bb[0]:bb[2], :]
            scaled = Image.fromarray(cropped).resize((INPUT_IMAGE_SIZE, INPUT_IMAGE_SIZE), Image.BILINEAR)
            cropped_faces.append(facenet.prewhiten(np.asarray(scaled)))
            boxes.append([int(max(det[i][0], 0)), int(max(det[i][1], 0)),
                          int(min(det[i][2], img_w)), int(min(det[i][3], img_h))])

        if not cropped_faces:
            result['num_faces'] = 0
            return result, timing

        result['num_faces'] = len(cropped_faces)
        batch = np.stack(cropped_faces, axis=0)
        feed_dict = {self.images_placeholder: batch, self.phase_train_placeholder: False}
        emb_array = self.sess.run(self.embeddings, feed_dict=feed_dict)
        timing['embed_ms'] = (time.perf_counter() - t0) * 1000

        t0 = time.perf_counter()
        predictions = self.model.predict_proba(emb_array)
        best_class_indices = np.argmax(predictions, axis=1)
        best_class_probabilities = predictions[np.arange(len(best_class_indices)), best_class_indices]
        timing['classify_ms'] = (time.perf_counter() - t0) * 1000

        for i in range(len(cropped_faces)):
            prob = float(best_class_probabilities[i])
            known, distance = prob >= threshold, None
            if self.gallery is not None:
                # Khoảng cách tới ảnh train gần nhất của lớp được chọn: 0 = giống hệt, lớn = khác người
                distance = float(np.linalg.norm(self.gallery[best_class_indices[i]] - emb_array[i], axis=1).min())
                known = known and distance <= self.max_distance
            name = self.class_names[best_class_indices[i]] if known else 'Unknown'
            result['faces'].append({'name': name, 'prob': prob, 'distance': distance, 'box': boxes[i]})

        largest = max(result['faces'], key=lambda f: (f['box'][2] - f['box'][0]) * (f['box'][3] - f['box'][1]))
        result['name'] = largest['name']
        result['prob'] = largest['prob']
        return result, timing

    def warm_up(self):
        # Chạy thử 1 lần để request đầu tiên không bị chậm (~4 s)
        dummy = np.zeros((480, 640, 3), dtype=np.uint8)  # cỡ khung hình USB Camera (640x480)
        align.detect_face.detect_face(dummy, MINSIZE, self.pnet, self.rnet, self.onet, THRESHOLD, FACTOR)
        # Ảnh đen không có mặt nên RNet/ONet chưa chạy, gọi thẳng 1 lần
        self.rnet(np.zeros((1, 24, 24, 3)))
        self.onet(np.zeros((1, 48, 48, 3)))
        self.sess.run(self.embeddings, feed_dict={
            self.images_placeholder: np.zeros((1, INPUT_IMAGE_SIZE, INPUT_IMAGE_SIZE, 3)),
            self.phase_train_placeholder: False})
        print('Warm-up xong, sẵn sàng nhận ảnh')
