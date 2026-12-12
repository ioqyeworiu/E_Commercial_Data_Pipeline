# Image dashboard cho Swarm: code + SQL COPY sẵn, không mount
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
