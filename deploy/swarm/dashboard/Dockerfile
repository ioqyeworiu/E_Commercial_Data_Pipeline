# Image dashboard dùng cho Swarm: code + SQL được COPY sẵn (worker không có mã nguồn, không mount).
# Build bằng scripts/04_build_push_dashboard.sh, script gom file vào thư mục tạm có đúng cấu trúc:
#   <ctx>/app/  = src/python/dashboard
#   <ctx>/sql/  = src/sql_script/clickhouse/query_dashboard
# Không thay thế src/python/dashboard/dashboard.dockerfile (bản dev, giữ nguyên).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false \
    DASHBOARD_SQL_DIR=/sql

WORKDIR /app
COPY app/requirements.txt .
RUN pip install -r requirements.txt

COPY app/ /app/
COPY sql/ /sql/

EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501"]
