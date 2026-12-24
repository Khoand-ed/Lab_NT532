"""Đo khả năng loại người lạ và chọn ngưỡng khoảng cách (MAX_DISTANCE trong face_engine.py).

SVM chỉ biết các lớp đã học, nên cần thêm điều kiện: khoảng cách đặc trưng tới ảnh train gần nhất của
lớp được chọn phải đủ nhỏ. Script tính, với từng ngưỡng khoảng cách:
  - người lạ bị nhận nhầm: lần lượt bỏ một thành viên khỏi tập train, coi ảnh của người đó là người lạ;
  - thành viên được nhận đúng: tách 30% ảnh gốc làm ảnh test (ảnh tăng cường của chúng cũng bị bỏ khỏi train).

Chạy (thư mục source/): python src/evaluate_unknown.py Dataset/processed_aug
"""
import argparse
import os
import sys

import numpy as np
from PIL import Image
from sklearn.svm import SVC

from evaluate import embed_all


def load(data_dir):
    images, labels, sources, augmented = [], [], [], []
    names = sorted(d for d in os.listdir(data_dir) if os.path.isdir(os.path.join(data_dir, d)))
    for c, name in enumerate(names):
        for file in sorted(os.listdir(os.path.join(data_dir, name))):
            stem, ext = os.path.splitext(file)
            if ext.lower() not in ('.png', '.jpg', '.jpeg'):
                continue
            images.append(np.asarray(Image.open(os.path.join(data_dir, name, file)).convert('RGB')))
            labels.append(c)
            augmented.append('_aug' in stem)
            sources.append('{}/{}'.format(c, stem.split('_aug')[0]))
    return images, np.array(labels), np.array(sources), np.array(augmented), names


def score(emb, labels, train, test):
    """(xác suất, khoảng cách, lớp dự đoán) của từng ảnh test."""
    model = SVC(kernel='linear', probability=True, random_state=666).fit(emb[train], labels[train])
    proba = model.predict_proba(emb[test])
    pred = model.classes_[proba.argmax(axis=1)]
    dist = [np.linalg.norm(emb[train & (labels == p)] - emb[t], axis=1).min() for t, p in zip(test, pred)]
    return proba.max(axis=1), np.array(dist), pred


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    parser = argparse.ArgumentParser(description='Đo khả năng loại người lạ')
    parser.add_argument('data_dir', nargs='?', default='Dataset/processed_aug')
    parser.add_argument('model', nargs='?', default='Models/20180402-114759.pb')
    parser.add_argument('--threshold', type=float, default=0.7)
    parser.add_argument('--repeats', type=int, default=10)
    args = parser.parse_args()

    images, labels, sources, augmented, names = load(args.data_dir)
    if len(names) < 3:
        sys.exit('Cần ít nhất 3 người (bỏ một người ra thì vẫn còn 2 lớp để train SVM)')
    emb = embed_all(images, args.model, 160, 100)

    stranger = []
    for c in range(len(names)):
        stranger.append(score(emb, labels, labels != c, np.where((labels == c) & ~augmented)[0])[:2])
    s_prob, s_dist = (np.concatenate(v) for v in zip(*stranger))

    rng = np.random.default_rng(1)
    member = []
    for _ in range(args.repeats):
        test = []
        for c in range(len(names)):
            originals = rng.permutation(np.where((labels == c) & ~augmented)[0])
            test.extend(originals[:max(1, round(0.3 * len(originals)))])
        test = np.array(test)
        prob, dist, pred = score(emb, labels, ~np.isin(sources, sources[test]), test)
        member.append((prob, dist, pred == labels[test]))
    m_prob, m_dist, m_ok = (np.concatenate(v) for v in zip(*member))

    print('\n{} ảnh người lạ, {} lượt ảnh thành viên, ngưỡng xác suất {}'.format(
        len(s_prob), len(m_prob), args.threshold))
    print('{:>18} {:>24} {:>24}'.format('Khoảng cách tối đa', 'Người lạ bị nhận nhầm', 'Thành viên nhận đúng'))
    for limit in (np.inf, 1.0, 0.95, 0.9, 0.85, 0.8, 0.75, 0.7):
        print('{:>18} {:>23.1f}% {:>23.1f}%'.format(
            'không dùng' if np.isinf(limit) else limit,
            100 * np.mean((s_prob >= args.threshold) & (s_dist <= limit)),
            100 * np.mean((m_prob >= args.threshold) & (m_dist <= limit) & m_ok)))


if __name__ == '__main__':
    main()
