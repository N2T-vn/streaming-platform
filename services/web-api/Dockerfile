FROM python:3.11-slim

# Build context: services/ (see infra/docker-compose.yml, service "web").
# The image keeps the repository layout so the app finds services/dashboard/public;
# Compose mounts data/reference read-only at /opt/app/data.
WORKDIR /opt/app
COPY web-api/requirements.txt services/web-api/requirements.txt
RUN pip install --no-cache-dir -r services/web-api/requirements.txt
COPY web-api/app services/web-api/app
COPY dashboard/public services/dashboard/public

WORKDIR /opt/app/services/web-api
EXPOSE 8000
# One worker: the Kafka consumer and the SSE clients share one in-memory hub.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
