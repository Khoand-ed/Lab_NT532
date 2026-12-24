import os

# IP:port của Kafka. Đổi trực tiếp ở đây hoặc đặt biến môi trường LAB6_KAFKA
kafka_ip = os.environ.get("LAB6_KAFKA", "192.168.1.146:9092")
