# Image Spark cho Swarm: giống dockerfile.spark ở thư mục gốc (spark + python-dotenv), build cho arm64 (AWS Graviton).
# Build + push: scripts/06_build_push_spark.sh. Không thay thế dockerfile.spark (bản dev, giữ nguyên).
FROM spark:4.2.0-scala2.13-java21-python3-ubuntu

USER root
RUN python3 -m pip install --no-cache-dir python-dotenv
USER spark
