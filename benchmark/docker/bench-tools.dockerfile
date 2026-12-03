# Image công cụ benchmark: sinh dữ liệu, nạp Kafka, thu số đo, vẽ biểu đồ.
#   docker compose -f benchmark/docker/bench-compose.yml build
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8 TZ=Asia/Ho_Chi_Minh
RUN apt-get update && apt-get install -y --no-install-recommends tzdata fonts-dejavu-core \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir \
        numpy==2.1.3 pandas==2.2.3 matplotlib==3.9.2 \
        confluent-kafka==2.6.1 clickhouse-connect==0.8.11 pyarrow==18.1.0

WORKDIR /repo/benchmark
